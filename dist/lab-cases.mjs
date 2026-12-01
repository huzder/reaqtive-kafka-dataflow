import { defaults, route } from './model.mjs';

export function sagaDesign(phases, options) {
  const total = phases.reduce((n, p) => n + p.ms, 0);
  const bottleneck = phases.reduce((slowest, p) => p.ms > slowest.ms ? p : slowest, phases[0]);
  const compensation = phases.filter(p => p.effect === 'compensate').map(p => p.name).reverse();
  const external = phases.some(p => p.effect !== 'pure');
  const spread = options.partitions > 1;
  // Stable example values show concrete addresses with the simulator's router.
  const keyPartition = 'P' + route('order-42', options.partitions);
  const orders = 'orders · ' + keyPartition + ' · key';
  const orderRisk = options.order
    ? 'Нужны сериализация запуска по бизнес-ключу и контроль версии до завершения всей саги.'
    : 'Порядок фаз одной саги задаётся публикацией продолжения. Разные саги могут завершаться в любом порядке.';
  const commit = {
    after: 'Сначала publish, затем commit. Сбой между ними даёт повтор входа и риск дубля продолжения.',
    before: 'Сначала commit, затем publish. Для надёжной передачи сначала сохраните продолжение в outbox. Без него сбой в этом окне теряет следующую фазу.',
    atomic: 'Kafka-транзакция сохраняет output и входной offset вместе. Читатели используют read_committed.',
    deferred: 'Фаза публикует продолжение, а commit приходит позднее. Фиксируйте только непрерывно обработанный префикс каждой партиции. Чем дольше задержка, тем шире окно replay.'
  }[options.commit];
  const retry = options.retry === 'dlq' || !options.budget
    ? 'Исчерпание бюджета сразу ведёт в DLQ. Исходный offset сохраняется после надёжной передачи.'
    : options.retry === 'inline'
      ? `Лимит inline retry — ${options.budget}, затем DLQ. Пока handler ждёт, consumer удерживает свою последовательную дорожку.`
      : `Лимит повторов через retry topic — ${options.budget}, затем DLQ. Диспетчер по NotBefore возвращает фазу с исходным routing key. Запоздалый повтор может завершиться после более новых записей.`;

  return {
    commit, retry, external, compensation, orderRisk, total, bottleneck,
    variants: [
      { id: 'inline', name: 'Цепочка внутри одного handler', transport: 'orders · исходный ключ · одна group',
        routes: phases.map(() => orders),
        plus: 'Одна входная запись и один handler. Простая последовательность и меньше записей в логе.',
        minus: `Worker занят примерно ${total} мс на сагу без учёта I/O. Сбой до commit повторит цепочку со входа, если прогресс фаз не сохранён.`,
        boundary: 'Kafka offset сохраняется после всей цепочки. При необходимости сохраняйте прогресс фаз отдельно.' },
      { id: 'key', name: 'Один топик, один routing key', transport: 'orders · key · одна group',
        routes: phases.map(() => orders),
        plus: 'Продолжение того же ключа остаётся в той же партиции при стабильном routing. Каждая фаза получает свой offset.',
        minus: 'Горячий ключ делит одну последовательную дорожку со всеми своими фазами. Другие сообщения ключа могут стоять между фазами.',
        boundary: commit },
      { id: 'rekey', name: 'Один топик, ключ с фазой', transport: 'orders · sagaId + phase · одна group',
        routes: phases.map((_, i) => `orders · P${route('saga-42:' + (i + 1), options.partitions)} · sagaId + phase${i + 1}`),
        plus: spread ? 'Разные фазы могут попасть на разные партиции и workers. Фазы одной саги запускаются последовательно.' : 'У каждой фазы отдельная запись, единый топик упрощает подписку.',
        minus: spread ? 'Возможны коллизии. Ключ больше не группирует весь поток по исходному бизнес-ключу.' : 'При одной партиции смена ключа не даёт распределения по workers.',
        boundary: commit },
      { id: 'topics', name: 'Отдельный топик и группа на фазу', transport: 'phase.N · исходный ключ · phase.N-workers',
        routes: phases.map((_, i) => `phase.${i + 1} · ${keyPartition} · key · G${i + 1}`),
        plus: `Фазы масштабируются независимо. Начните проверку ёмкости с «${bottleneck.name}» (${bottleneck.ms} мс).`,
        minus: 'Больше топиков и групп. Порядок внутри партиции действует в пределах своей фазы.',
        boundary: commit },
      { id: 'groups', name: 'Один топик, группа на фазу', transport: 'orders · key · фильтр по phase',
        routes: phases.map((_, i) => `${orders} · G${i + 1}`),
        plus: 'У фаз отдельные курсоры, масштабирование и политика обработки.',
        minus: `Каждая из ${phases.length} групп читает весь топик. Каждая группа фильтрует чужие фазы и продвигает свой offset.`,
        boundary: commit },
      { id: 'orchestrator', name: 'Оркестратор с сохранением состояния', transport: 'commands → worker → results → orchestrator',
        routes: phases.map((_, i) => `commands.${i + 1} · P${route('saga-42', options.partitions)} · sagaId → results`),
        plus: 'В одном месте видны статус, таймауты, переходы и порядок компенсаций. Удобен, когда нужен контроль прогресса.',
        minus: 'Нужно хранить версию состояния, дедуплицировать ответы и надёжно публиковать команды. Больше записей и переходов.',
        boundary: 'Состояние саги и команда на публикацию сохраняются вместе через outbox. После повтора результат сверяется с версией фазы.' }
    ]
  };
}

const base = { ...defaults, changeAt: -1, warm: 0, commit: 0, rate: 8, duration: 4 };
const workers = n => [{ ...defaults.groups[0], before: n, after: n }, defaults.groups[1]];
const run = (partitions, consumers, changes = {}) =>
  ({ ...base, partitions, afterPartitions: partitions, groups: workers(consumers), ...changes });

export const streamCases = {
  consumers: {
    name: 'Consumers не успевают за входом', symptom: 'Lag растёт при равномерном распределении и занятых consumers.',
    change: 'Добавляем consumers: 2 → 4 при четырёх партициях.',
    lesson: 'Четыре назначенных workers успевают за входом. Эффект зависит от доступных партиций и равномерности очереди.',
    before: run(4, 2), after: run(4, 4)
  },
  partitions: {
    name: 'Лишние consumers простаивают', symptom: 'Четыре consumers подключены, но только два получили работу.',
    change: 'Сравниваем топики с 2 и 4 партициями с начала прогона.',
    lesson: 'При двух партициях потолок — два назначенных consumer. При расширении живого топика старые записи сохраняют свою партицию.',
    before: run(2, 4), after: run(4, 4)
  },
  hot: {
    name: 'Горячий ключ забивает одну партицию', symptom: 'Один ключ A поступает быстрее, чем его может обработать последовательный handler. Остальные workers свободны.',
    change: 'Добавляем consumers: 2 → 4 при том же входном потоке из одного ключа.',
    lesson: 'Общий параллелизм растёт, но lag горячей партиции сохраняется. Нужен более быстрый handler или декомпозиция ключа с пересмотром гарантий порядка.',
    before: run(4, 2, { keys: 'single' }), after: run(4, 4, { keys: 'single' })
  },
  batching: {
    name: 'Редкие события долго ждут публикации', symptom: 'Малый RPS редко заполняет producer batch. Записи ждут таймера.',
    change: 'Уменьшаем linger: 2,0 → 0,2 с при batch size 8.',
    lesson: 'Задержка от входа до публикации падает. Цена — больше flush и более мелкие батчи.',
    before: run(4, 4, { rate: 2, batch: 8, linger: 20 }), after: run(4, 4, { rate: 2, batch: 8, linger: 2 }),
    focus: 'publish'
  },
  rebalance: {
    name: 'Ребаланс возвращает обработанные записи', symptom: 'Handler успел закончиться, но commit задержался до смены состава группы.',
    change: 'Сокращаем задержку commit с 1,2 с до 0. Ребаланс в обоих прогонах на 2,0 с.',
    lesson: 'Уменьшается окно повторной обработки завершённых записей. Записи, прерванные внутри handler, всё ещё могут быть получены повторно.',
    before: structuredClone(defaults), after: { ...structuredClone(defaults), commit: 0 },
    focus: 'replay'
  },
  filtering: {
    name: 'Дорогой handler обрабатывает лишние события', symptom: 'Бизнесу нужны только записи с ключом A. Полная проекция тратит бюджет handler на остальные ключи.',
    change: 'Применяем фильтр по ключу A до запуска handler.',
    lesson: 'Работа handler уменьшается, а курсор группы продолжает продвигаться. Выбор допустим, если остальные события не нужны этой проекции.',
    before: run(4, 2), after: run(4, 2, { strategy: 'filter' })
  },
  hol: {
    name: 'Быстрые сообщения ждут медленного (HOL)', symptom: 'Один worker последовательно читает разные партиции. Медленный A задерживает быстрые B.',
    change: 'Назначаем P0 и P1 разным consumers.',
    lesson: 'Если A и B в одной партиции, добавление consumer проблему не устранит. Граница изоляции здесь — разные партиции.',
    example: 'hol'
  },
  buffer: {
    name: 'Локальная очередь бесконтрольно растёт', symptom: 'Fetch забирает записи быстрее, чем handler успевает их обрабатывать.',
    change: 'Вводим bounded buffer и pause/resume на 24/12 записях.',
    lesson: 'Объём локальной очереди ограничивается. Невзятые записи остаются в Kafka, а пропускная способность handler остаётся прежней.',
    example: 'buffer'
  },
  downstream: {
    name: 'Downstream ограничивает пропускную способность', symptom: 'Consumers готовы обрабатывать больше записей, чем допускает общий ресурс.',
    change: 'Увеличиваем ёмкость общего ресурса: 3 → 6 операций/с при тех же 8 consumers.',
    lesson: 'Дополнительные consumers сами по себе не снимают общий лимит. При прежней ёмкости они разделят те же 3 операции/с.',
    example: 'downstream'
  }
};

export function queueExample(kind, improved) {
  const points = [], records = [], events = [], intervals = [], cursors = [];
  const queue = [], running = [];
  const lanes = kind === 'hol'
    ? (improved ? [{id:'C0',label:'C0 · P0'},{id:'C1',label:'C1 · P1'}] : [{id:'C0',label:'C0 · P0, P1'}])
    : [{id:'batch',label:kind === 'buffer' ? 'fetch / handler' : 'Общий ресурс'}];
  const offsets = [0,0];
  const completed = [new Set(),new Set()];
  let done = 0, peak = 0, fastWait = [], paused = false, fetched = 0;
  const add = (tick,key,partition,duration) => {
    const record={id:records.length,partition,offset:offsets[partition]++,time:tick*1000,key,label:key};
    records.push(record);
    events.push({time:tick*1000,kind:'publish',text:'P'+partition+'@'+record.offset+' · вход '+key,record:record.id});
    return {key,tick,duration,record};
  };
  const commit = (job,tick) => {
    const {record}=job;
    completed[record.partition].add(record.offset);
    let next=0;
    while(completed[record.partition].has(next))next++;
    cursors.push({time:tick*1000,partition:record.partition,group:'worker',next});
    events.push({time:tick*1000,kind:'commit',text:'P'+record.partition+' · commit '+next,record:record.id});
  };
  for (let t = 0; t <= 20; t++) {
    if (kind === 'hol') {
      for (let i = running.length - 1; i >= 0; i--) {
        if (running[i].end > t) continue;
        const job=running.splice(i, 1)[0];
        done++;
        events.push({time:t*1000,kind:'complete',text:'Handler завершён · '+job.key,record:job.record.id});
        commit(job,t);
      }
      if (t === 0 || t === 10) queue.push(add(t,'A',0,7));
      if (t % 2 === 1) queue.push(add(t,'B',1,1));
      const slots = improved ? ['A', 'B'] : ['all'];
      for (const slot of slots) {
        if (running.some(r => r.slot === slot)) continue;
        const index = queue.findIndex(j => slot === 'all' || j.key === slot);
        if (index < 0) continue;
        const [job] = queue.splice(index, 1);
        running.push({...job,slot,end:t+job.duration});
        const lane=improved&&slot==='B'?'C1':'C0';
        intervals.push({lane,start:t*1000,end:(t+job.duration)*1000,label:job.key,record:job.record.id,status:'work'});
        events.push({time:t*1000,kind:'receive',text:lane+' получил '+job.key,record:job.record.id});
        if (job.key === 'B') fastWait.push(t - job.tick);
      }
      points.push(queue.length);
    } else if (t > 0) {
      for(let i=0;i<8;i++)add(t,i%2?'B':'A',0,0);
      const produced = t * 8;
      const previous=done;
      if (kind === 'buffer') {
        if (improved && paused && fetched - done <= 12) {
          paused=false;
          events.push({time:t*1000,kind:'resume',text:'resume fetch · буфер ≤ 12'});
        }
        if (!paused) {
          const count=Math.min(8,produced-fetched,improved?24-(fetched-done):Infinity);
          fetched+=count;
          events.push({time:t*1000,kind:'fetch',text:'Fetch '+count+' · в буфере '+(fetched-done)});
        }
        peak = Math.max(peak, fetched - done);
        if(improved&&!paused&&fetched-done>=24){
          paused=true;
          events.push({time:t*1000,kind:'pause',text:'pause fetch · буфер 24'});
        }
        done += Math.min(3, fetched - done);
        points.push(fetched - done);
      } else {
        done += Math.min(8, improved ? 6 : 3, produced - done);
        points.push(produced - done);
      }
      for(let index=previous;index<done;index++){
        const record=records[index];
        intervals.push({lane:'batch',start:t*1000,end:t*1000,label:record.key,record:record.id,status:'work'});
      }
      if(done>previous){
        events.push({time:t*1000,kind:'complete',text:'Завершено за шаг '+(done-previous)+' · всего '+done,record:records[done-1].id});
        cursors.push({time:t*1000,partition:0,group:'worker',next:done});
      }
    } else points.push(0);
  }
  const final = points.at(-1);
  const meanWait = fastWait.length ? fastWait.reduce((a,b) => a + b, 0) / fastWait.length : 0;
  const metrics = kind === 'hol'
    ? { 'B ждёт в среднем, с': Math.round(meanWait * 10) / 10, 'Записей в очереди': final, 'Завершено всего': done }
    : kind === 'buffer'
      ? { 'Пик локального буфера': peak, 'Осталось в Kafka до fetch': 160 - fetched, 'Завершено всего': done }
      : { 'Операций/с': done / 20, 'Consumer lag': final, 'Завершено всего': done };
  return { points,metrics,axis:kind==='hol'?'Записей в очереди':kind==='buffer'?'Локальный буфер':'Consumer lag',
    records,events,intervals,cursors,lanes };
}
