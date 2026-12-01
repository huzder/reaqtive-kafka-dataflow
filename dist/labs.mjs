import { prepare, simulate } from './runtime.mjs';
import { sagaDesign, streamCases, queueExample } from './lab-cases.mjs';
import { openSimulation } from './simulator-link.mjs';

const el = id => document.getElementById(id);
const escape = val => String(val).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'})[c]);
const number = (n, min, max) => Math.round(Math.max(min, Math.min(max, Number(n) || min)));
const format = n => typeof n === 'number' ? n.toLocaleString('ru-RU',{maximumFractionDigits:1}) : n;
const phases = [
  { id: 1, name: 'Зарезервировать товар', ms: 10, effect: 'compensate' },
  { id: 2, name: 'Списать оплату', ms: 80, effect: 'compensate' },
  { id: 3, name: 'Подтвердить заказ', ms: 10, effect: 'external' }
];
let phaseId = 3;
let selectedVariant = 'key';
let loadedSimulator;
let loadedOperators;
let request = 0;
const cachedCases = new Map();

function showPage() {
  const hash = location.hash.slice(1).split('/')[0];
  const page = ['saga','streams','operators'].includes(hash) ? hash : 'simulator';
  for (const link of document.querySelectorAll('[data-lab]')) {
    const id = link.dataset.lab;
    el(id).hidden = id !== page;
    if (id === page) link.setAttribute('aria-current','page');
    else link.removeAttribute('aria-current');
  }
  if (page === 'simulator') {
    loadedSimulator ??= import('./app.mjs').catch(console.error);
    if (location.hash === '#simulator/guide') loadedSimulator.then(() => el('guide').scrollIntoView());
  } else if (page === 'streams') {
    showStream();
  } else if (page === 'operators') {
    loadedOperators ??= import('./operators.mjs').catch(console.error);
  }
  if (location.hash !== '#simulator/guide') window.scrollTo(0,0);
}

function renderPhases(focus) {
  el('phase-list').innerHTML = phases.map((p, i) => `<div class="phase-row" data-phase="${p.id}">
    <div class="phase-top"><label>Фаза ${i+1}<input data-field="name" maxlength="60" type="text" value="${escape(p.name)}"></label>
    <div class="phase-actions">
      <button class="button" type="button" data-action="up" aria-label="Фазу ${i+1} выше" ${i === 0 ? 'disabled' : ''}>↑</button>
      <button class="button" type="button" data-action="down" aria-label="Фазу ${i+1} ниже" ${i === phases.length-1 ? 'disabled' : ''}>↓</button>
      <button class="button" type="button" data-action="delete" aria-label="Удалить фазу ${i+1}" ${phases.length === 1 ? 'disabled' : ''}>×</button>
    </div></div>
    <div class="phase-meta"><label>Время, мс<input data-field="ms" type="number" min="1" max="60000" value="${p.ms}"></label>
    <label>Побочный эффект<select data-field="effect"><option value="pure" ${p.effect==='pure'?'selected':''}>Нет внешнего эффекта</option>
    <option value="external" ${p.effect==='external'?'selected':''}>Внешняя операция</option>
    <option value="compensate" ${p.effect==='compensate'?'selected':''}>Нужна компенсация</option></select></label></div>
    </div>`).join('');
  el('phase-add').disabled = phases.length >= 8;
  if (focus) el('phase-list').querySelector(`[data-phase="${focus}"] input`)?.focus();
  renderSaga();
}

function sagaOptions() {
  return {
    order: el('saga-order').checked,
    partitions: number(el('saga-partitions').value,1,8),
    commit: el('saga-commit').value,
    retry: el('saga-retry').value,
    retryScope: el('saga-retry-scope').value,
    budget: number(el('saga-budget').value,0,8)
  };
}

function renderSaga() {
  const options = sagaOptions();
  const steps = phases.map((p,i) => ({...p,name:p.name.trim() || `Фаза ${i+1}`}));
  const design = sagaDesign(steps, options);
  const current = design.variants.find(v => v.id === selectedVariant);
  const terminal = steps.length === 1;
  const hasHandoff = !terminal && current.id !== 'inline';
  const alternatives = design.variants.map(v => `<button class="variant-pick" type="button" data-choice="${v.id}" aria-pressed="${v === current}"><strong>${v.name}</strong><span>${v.transport}</span></button>`).join('');
  const routeLabel = current.id === 'orchestrator' || current.id === 'rekey'
    ? 'Пример маршрута для saga-42.' : 'Пример маршрута для order-42.';
  const routes = steps.map((p,i) => `<li><strong>${escape(p.name)}</strong><code>${escape(current.routes[i])}</code><span>${format(p.ms)} мс</span></li>`).join('');
  el('saga-variants').innerHTML = `<p class="lab-note">Сумма длительностей фаз <strong>${format(design.total)} мс</strong> без очередей, задержек Kafka и повторов.</p>
    <div class="variant-choices" role="group" aria-label="Топология саги">${alternatives}</div>
    <p class="route-example">${routeLabel}</p>
    <ol class="phase-flow" aria-label="Маршрут фаз">${routes}</ol>
    <dl class="tradeoffs">
      <div><dt>Плюсы</dt><dd>${escape(current.plus)}</dd></div>
      <div><dt>Минусы</dt><dd>${escape(current.minus)}</dd></div>
    </dl>`;
  const external = design.external ? 'Внешние операции требуют идемпотентности. Привяжите ключ операции к sagaId и фазе, а Kafka-транзакцию используйте для Kafka output и offset.' : 'Для дедупликации повторной публикации используйте sagaId + phase как идентификатор перехода.';
  const compatibility = options.order && options.retry === 'bounce' && options.budget
    ? ' При возврате из retry удерживайте следующий запуск этого ключа до завершения прежней саги или ставьте проверку последовательности.' : '';
  const retry = options.retry === 'dlq' || !options.budget
    ? design.retry
    : current.id === 'inline' && options.retry === 'bounce'
      ? `До ${options.budget} возвратов через retry topic, затем DLQ. Без сохранённого checkpoint worker переисполнит цепочку с входа. С checkpoint можно продолжить с упавшей фазы.`
      : design.retry;
  el('saga-budget').disabled = options.retry === 'dlq';
  const canRetryPublication = hasHandoff && options.retry !== 'dlq' && options.budget > 0;
  el('saga-retry-scope').disabled = !canRetryPublication;
  const publicationRetry = !canRetryPublication ? '' : options.retryScope === 'publication'
    ? ' После сбоя публикации повторно отправляется сохранённый результат фазы. Храните результат и идентификатор продолжения до подтверждения.'
    : ' После сбоя публикации handler выполняется заново. Внешние эффекты должны быть идемпотентными.';
  el('saga-failures').innerHTML = `<dl class="failure-list">
    <div><dt>Публикация и commit</dt><dd>${escape(terminal && current.id !== 'orchestrator' ? 'Фаза терминальная. Commit после завершения эффекта или надёжной передачи ответственности.' : current.boundary)}</dd></div>
    <div><dt>Повтор и DLQ</dt><dd>${escape(retry + publicationRetry + ' Если передача в retry или DLQ не удалась, исходный offset остаётся без commit.')}</dd></div>
    <div><dt>Порядок</dt><dd>${escape((hasHandoff ? design.orderRisk : options.order ? 'Удерживайте последовательный запуск по ключу до финального эффекта.' : 'Handler исполняет фазы по очереди.') + compatibility)}</dd></div>
    <div><dt>Идемпотентность</dt><dd>${escape(external)}</dd></div>
    ${design.compensation.length ? `<div><dt>Компенсация</dt><dd>Успешно завершённые фазы компенсируются в обратном порядке: ${design.compensation.map(escape).join(' → ')}. Компенсации также нуждаются в собственном ключе идемпотентности.</dd></div>` : ''}
    </dl>`;
}

el('phase-list').addEventListener('input', event => {
  const field = event.target.dataset.field;
  if (!field) return;
  const p = phases.find(p => p.id === Number(event.target.closest('[data-phase]').dataset.phase));
  p[field] = field === 'ms' ? number(event.target.value,1,60000) : event.target.value;
  renderSaga();
});
el('phase-list').addEventListener('change', event => {
  if (event.target.dataset.field === 'ms') event.target.value = number(event.target.value,1,60000);
});
el('phase-list').addEventListener('click', event => {
  const button = event.target.closest('[data-action]');
  if (!button) return;
  const id = Number(button.closest('[data-phase]').dataset.phase);
  const i = phases.findIndex(p => p.id === id);
  if (button.dataset.action === 'delete') {
    phases.splice(i,1);
    renderPhases(phases[Math.min(i,phases.length-1)].id);
    return;
  }
  const j = i + (button.dataset.action === 'up' ? -1 : 1);
  [phases[i], phases[j]] = [phases[j], phases[i]];
  renderPhases(id);
});
el('phase-add').addEventListener('click', () => {
  phases.push({id:++phaseId, name:'', ms:10, effect:'pure'});
  renderPhases(phaseId);
});
document.querySelector('.lab-details').addEventListener('change', event => {
  if (event.target.type === 'number') event.target.value = number(event.target.value,Number(event.target.min),Number(event.target.max));
  renderSaga();
});
el('saga-variants').addEventListener('click', event => {
  const button = event.target.closest('[data-choice]');
  if (!button) return;
  selectedVariant = button.dataset.choice;
  renderSaga();
  el('saga-variants').querySelector(`[data-choice="${selectedVariant}"]`).focus({preventScroll:true});
});

function streamMetrics(trace, focus) {
  const group = trace.frames.at(-1).groups[0];
  if (focus === 'publish') {
    const published = trace.logs.flat();
    const wait = published.reduce((total, row) => total + (row.time-row.acceptedAt)*100,0);
    return {
      'Ожидание публикации, мс (сред.)': published.length ? wait/published.length : 0,
      'Flush за прогон': trace.events.filter(e=>e.kind==='flush').length,
      'В буфере к концу': trace.frames.at(-1).buffered
    };
  }
  if (focus === 'replay') {
    const completed = new Set();
    let duplicates = 0;
    for (const e of trace.events) {
      if (e.group !== 0) continue;
      if (e.kind === 'complete') completed.add(e.entry.id);
      if (e.kind === 'replay' && completed.has(e.entry.id)) duplicates++;
    }
    return {'Повторный receive':group.replay,'Из них после handler':duplicates,'Отклонённые commits':group.rejected};
  }
  return {'Consumer lag':group.lag,'Завершено handler':group.processed,'Назначено / idle':`${group.assigned} / ${group.idle}`};
}

function traceComparison(named) {
  const a = simulate(named.before);
  const b = simulate(named.after);
  const before = { metrics: streamMetrics(a,named.focus) };
  const after = { metrics: streamMetrics(b,named.focus) };
  const point = f => named.focus === 'publish' ? f.buffered
    : named.focus === 'replay' ? f.groups[0].window
    : f.groups[0].lag;
  before.points = a.frames.map(point);
  after.points = b.frames.map(point);
  const axis = named.focus === 'publish' ? 'Записей в producer buffer' : named.focus === 'replay' ? 'Окно replay' : 'Consumer lag';
  return {before,after,axis,label:'Прогоны Reaqtive · 20 с'};
}

function plot(a,b,axis) {
  const max = Math.max(1, ...a, ...b);
  const x = i => 55 + 605 * i;
  const y = n => 156 - 112 * n/max;
  const points = vals => vals.map((n,i)=>`${x(i/(vals.length-1)).toFixed(1)},${y(n).toFixed(1)}`).join(' ');
  const grid = [0, .5,1].map(v=>`<line x1="55" x2="660" y1="${y(max*v)}" y2="${y(max*v)}"/><text x="44" y="${y(max*v)+4}" text-anchor="end">${format(max*v)}</text>`).join('');
  const ticks = [0,.25,.5,.75,1].map(v=>`<text x="${x(v)}" y="177" text-anchor="middle">${v*20} с</text>`).join('');
  return `<div class="stream-plot"><svg viewBox="0 0 692 190" role="img" aria-label="${escape(axis)} до и после">
    <text x="55" y="23" class="plot-title">${escape(axis)}</text>${grid}${ticks}
    <polyline points="${points(b)}" stroke="#70e4b5" stroke-width="5"/>
    <polyline points="${points(a)}" stroke="#ffc081" stroke-width="3" stroke-dasharray="6 4"/>
    </svg><span class="plot-key before-key">До</span><span class="plot-key after-key">После</span></div>`;
}

async function showStream() {
  const token = ++request;
  const key = el('stream-case').value;
  const named = streamCases[key];
  const area = el('stream-results');
  try {
    if (!cachedCases.has(key)) {
      if (named.example) {
        const before = queueExample(named.example,false);
        const after = queueExample(named.example,true);
        cachedCases.set(key,{before,after,axis:before.axis,label:'Учебная модель · 20 с'});
      } else {
        area.textContent = 'Считаю два прогона…';
        await prepare();
        if (token !== request) return;
        cachedCases.set(key,traceComparison(named));
      }
    }
    const {before,after,axis,label} = cachedCases.get(key);
    const rows = Object.entries(before.metrics).map(([label,value])=>`<tr><th scope="row">${escape(label)}</th><td>${escape(format(value))}</td><td>${escape(format(after.metrics[label]))}</td></tr>`).join('');
    area.innerHTML = `<div class="symptom"><h2>${escape(named.name)}</h2><p>${escape(named.symptom)}</p><p class="intervention">${escape(named.change)}</p></div>
      <div class="stream-data"><div>${plot(before.points,after.points,axis)}</div><div class="metric-box"><p>${label}</p>
      <table class="comparison-table"><thead><tr><th scope="col">Метрика</th><th scope="col">До</th><th scope="col">После</th></tr></thead><tbody>${rows}</tbody></table></div></div>
      <p class="stream-lesson">${escape(named.lesson)}</p>`;
  } catch (error) {
    if (token === request) area.textContent='Сравнение не загрузилось. Обновите страницу, чтобы повторить запуск.';
    console.error(error);
  }
}

el('stream-case').innerHTML = Object.entries(streamCases).map(([id,c])=>`<option value="${id}">${escape(c.name)}</option>`).join('');
el('stream-case').addEventListener('change',showStream);
window.addEventListener('hashchange',showPage);
renderPhases();
showPage();

el('saga-load').addEventListener('click',()=>openSimulation({
  kind:'saga',
  config:{phases:phases.map((p,i)=>({...p,name:p.name.trim()||'Фаза '+(i+1)})),options:sagaOptions(),variant:selectedVariant,
    failurePhase:-1,failureMode:'handler',failureCount:1}
},el('saga-load')));
el('stream-load').addEventListener('click',()=>openSimulation({
  kind:'streams',config:{key:el('stream-case').value}
},el('stream-load')));
