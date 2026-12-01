export const horizon = 2600;
export const step = 50;

const fixtures = {
  bursts: [
    [100, 'A', 10], [200, 'A', 14], [300, 'B', 9], [350, 'A', 22], [550, 'B', 31],
    [800, 'A', 8], [900, 'A', 37], [1050, 'B', 14], [1450, 'B', 28],
    [1650, 'A', 19], [1750, 'B', 42], [2350, 'A', 33]
  ],
  continuous: [
    ...Array.from({length: 25}, (_, i) => [(i + 1) * 100, 'A', 7 + i * 4 % 38]),
    [250, 'B', 24], [1250, 'B', 15], [2250, 'B', 32]
  ]
};

export const operators = {
  debounce: {
    label: 'Debounce', title: 'Debounce / Throttle в Rx',
    summary: 'По каждому ключу выпускает последнее значение после паузы. Следующее значение того же ключа переносит таймер.',
    param: ['Пауза, мс', 100, 1000, 50, 300],
    caveat: 'При частом потоке ключ может долго не давать результата. Замещённую запись можно зачесть как пропуск, но commit через ещё ожидающий offset потеряет значение при рестарте, если оно и таймер не сохранены.'
  },
  throttle: {
    label: 'Throttle first', title: 'Throttle first / leading edge',
    summary: 'По каждому ключу сразу выдаёт первое значение. До конца интервала новые значения того же ключа пропускаются.',
    param: ['Интервал, мс', 100, 1000, 50, 400],
    caveat: 'Это политика с потерями. Для ограничения скорости с доставкой всех значений нужен буфер или регулятор нагрузки. При восстановлении сохраните момент следующего допуска либо воспроизведите состояние из истории.'
  },
  sample: {
    label: 'Sample', title: 'Sample / периодический снимок',
    summary: 'В конце каждого окна выдаёт последнее новое значение ключа. Если за окно ключ не обновился, выдачи нет.',
    param: ['Период, мс', 100, 1000, 50, 500],
    caveat: 'Подходит для периодических снимков состояния. Промежуточные изменения исчезают. Сохраните последний pending-элемент и границу окна для каждого ключа.'
  },
  buffer: {
    label: 'Buffer', title: 'Buffer / пакет по времени',
    summary: 'Собирает все значения каждого ключа за фиксированное окно и отдаёт их пакетом. Пустые окна пропускаются.',
    param: ['Окно, мс', 100, 1000, 50, 500],
    caveat: 'Пакет хранит provenance всех исходных записей. Продвигайте offset после надёжной выдачи пакета либо сохранения его состояния. В рабочем коде ограничьте и длительность, и размер буфера.'
  },
  reduce: {
    label: 'Reduce', title: 'Reduce / сумма по закрытому окну',
    summary: 'Суммирует значения отдельно по ключам и выдаёт один результат при закрытии окна. У Kafka-топика нет естественного OnCompleted.',
    param: ['Окно, мс', 100, 1000, 50, 500],
    caveat: 'Агрегат включает все исходные offsets. Старта с одного committed offset недостаточно для восстановления уже открытого агрегата, если его состояние не сохранено и вход для него больше не будет реплеиться.'
  },
  scan: {
    label: 'Scan', title: 'Scan / накопление на каждом входе',
    summary: 'Выпускает текущую сумму после каждой записи. Ключи A и B накапливаются независимо.',
    caveat: 'Пример начинает с 0. При рестарте восстановите накопитель на точке commit либо переиграйте историю. Дедупликация нужна, если одна запись может повторно попасть в уже восстановленное состояние.'
  },
  map: {
    label: 'Map', title: 'Map / преобразование значения',
    summary: 'Умножает значение на коэффициент, сохраняя ключ и адрес входной Kafka-записи.',
    param: ['Множитель', 1, 8, 1, 2],
    caveat: 'У результата остаётся источник P0@offset. Если пишете результат в другой топик, у новой записи будет собственный offset.'
  },
  filter: {
    label: 'Filter', title: 'Filter / отсев по предикату',
    summary: 'Выдаёт значения не ниже порога. Остальные остаются в физическом логе и считаются обработанными для этой проекции.',
    param: ['Порог ≥', 0, 80, 1, 20],
    caveat: 'Пропуски учитываются в прогрессе группы. Например, пропущенный offset 3 не разрешает commit 4, если offset 2 ещё ждёт завершения. Другие группы видят исходный лог.'
  }
};

export function experiment(id, fixture, value) {
  const input = fixtures[fixture].map(([time, key, data]) => ({time, key, data}))
    .sort((a,b) => a.time - b.time).map((r, offset) => ({...r, offset}));
  const lanes = new Map();
  const output = [];
  const verdicts = [];
  const timerOperators = ['sample','buffer','reduce'];
  const settle = (r, time, cause) => { verdicts[r.offset] = {time, cause}; };
  const publish = (rows, time, data) => {
    output.push({time, data, key:rows[0].key, offsets:rows.map(r=>r.offset)});
    for (const r of rows) settle(r,time,'output');
  };
  function flush(lane, time) {
    if (lane.pending.length === 0) return;
    if (id === 'buffer') publish(lane.pending,time,lane.pending.map(r=>r.data));
    else if (id === 'reduce') publish(lane.pending,time,lane.pending.reduce((n,r)=>n+r.data,0));
    else publish(lane.pending,time,lane.pending.at(-1).data);
    lane.pending = [];
  }

  let index = 0;
  for (let time = 0; time <= horizon; time += step) {
    for (const lane of lanes.values()) {
      if ((id === 'debounce' && lane.until === time) || (timerOperators.includes(id) && time % value === 0)) flush(lane,time);
    }
    while (input[index]?.time === time) {
      const r = input[index++];
      if (!lanes.has(r.key)) lanes.set(r.key,{pending:[],until:0,sum:0});
      const lane = lanes.get(r.key);
      switch (id) {
        case 'debounce':
        case 'sample':
          if (lane.pending.length) settle(lane.pending[0],time,'replace');
          lane.pending = [r];
          if (id === 'debounce') lane.until = time + value;
          break;
        case 'throttle':
          if (time < lane.until) settle(r,time,'rate');
          else {
            publish([r],time,r.data);
            lane.until = time + value;
          }
          break;
        case 'buffer':
        case 'reduce':
          lane.pending.push(r);
          break;
        case 'scan':
          lane.sum += r.data;
          publish([r],time,lane.sum);
          break;
        case 'map':
          publish([r],time,r.data * value);
          break;
        case 'filter':
          if (r.data >= value) publish([r],time,r.data);
          else settle(r,time,'filter');
          break;
      }
    }
  }
  return {input,output,verdicts};
}

export function inspectOffsets({input,verdicts}, time) {
  const arrived = input.filter(r=>r.time <= time);
  const done = r => verdicts[r.offset]?.time <= time;
  const pending = arrived.filter(r => !done(r));
  const next = pending[0]?.offset ?? arrived.length;
  return {next,pending,arrived,done,following:arrived.filter(r=>r.offset>next&&done(r)).length};
}
