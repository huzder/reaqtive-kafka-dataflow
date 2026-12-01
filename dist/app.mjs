import { END, TICK, preset, presets, route } from './model.mjs';

import { prepare, simulate } from './runtime.mjs';
import { buildImported } from './import-trace.mjs';
import { createImportedView, milliseconds } from './import-view.mjs';

const loading = document.getElementById('loading');
await loadingSimulation();

async function loadingSimulation() {
  try {
    await prepare();
  } catch (error) {
    loading.textContent = 'Движок не загрузился. Обновите страницу, чтобы повторить запуск.';
    throw error;
  }
}

const $ = id => document.getElementById(id);
const captions = {
  execution: 'Одна дорожка на consumer. Блоки показывают фактические интервалы обработки.',
  ordering: 'Одинаковый цвет означает один ключ. Сравните его адреса и интервалы на разных дорожках.',
  lag: 'Lag от committed, очередь от processing и окно возможного replay.',
  recovery: 'Публикации фаз, повторные попытки и накопление записей в retry и DLQ.'
};
const eventNames = {
  assignment: 'assign', receive: 'receive', replay: 'replay', complete: 'done', interrupt: 'revoke',
  commit: 'commit', rejected: 'reject', config: 'config', setup: 'setup', restore: 'restore',
  input: 'input', flush: 'flush', publish: 'publish', filter: 'skip',
  retry: 'retry', dlq: 'DLQ', failure: 'failure'
};
const filters = {
  runtime: ['assignment','receive','replay','complete','interrupt','commit','rejected','restore','config','setup','filter','failure'],
  config: ['assignment','config','setup','restore','interrupt','rejected'],
  producer: ['input','flush','publish'],
  recovery: ['replay','retry','dlq','failure']
};

let config = preset('rebalance');
let result = simulate(config);
let baseline = null;
let baselineResult = null;
let now = 0;
let timer = null;
let view = 'execution';
let scope = '0';
let selected = null;
let imported = null;
const importedView = createImportedView({
  seek: time => {
    stop();
    if(time === null) { render(); return; }
    const index=imported.times.findIndex(t=>t>=time);
    seek(index<0?lastTick():index);
  },
  rebuild: request => loadImported(request)
});
const lastTick = () => imported ? imported.times.length-1 : END;
const originalLogCaption = document.querySelector('.log-card .section-header p').innerHTML;


const numberFields = {
  partitions: [1,8], afterPartitions: [1,8], changeAt: [0,END,10],
  restoreAt: [0,END,10], restorePartition: [0,7], restoreOffset: [0,400],
  rate: [0,20], warm: [0,40], burst: [0,30], duration: [1,50,10],
  failure: [0,20], timeout: [0,50,10], batch: [1,16], linger: [0,50,10],
  commit: [0,50,10], retries: [0,5], retryDelay: [1,50,10]
};
const menuFields = ['keys', 'strategy', 'workflow'];
const workloads = ['rate','warm','burst','duration','keys','failure','timeout'];
const shortOffset = n => n === undefined ? '—' : n;
const num = (value, places = 1) => value.toLocaleString('ru-RU', { maximumFractionDigits: places });
const seconds = time => (time / 10).toFixed(1).replace('.', ',') + ' с';
const esc = value => String(value).replace(/[&<>"']/g, ch => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch]));
const clamp = (n, min, max) => Math.min(max, Math.max(n, Number.isFinite(n) ? n : min));
const groupIndices = () => scope === 'all' ? [0,1] : [Number(scope)];

function readNumber(field, limits) {
  const [min, max, scale = 1] = limits;
  return clamp(Math.round(field.valueAsNumber * scale), min, max);
}

function offsetLimits() {
  return result.frames[0].lengths.map((_, p) => result.logs[p].filter(e => e.cause === 'history').length);
}

function renderOffsets() {
  const limits = offsetLimits();
  $('initial-offsets').innerHTML = config.groups.map((group, i) => {
    const fields = limits.map((max, p) => {
      if ((group.subscription === 'even' && p % 2) || (group.subscription === 'p0' && p)) return '';
      return `<label>P${p}<input type="number" min="0" max="${max}" placeholder="0"
        aria-label="Стартовый offset G${i}, P${p}" title="История: ${max} записей"
        data-offset-group="${i}" data-offset-partition="${p}" value="${group.offsets[p] ?? ''}"></label>`;
    }).join('');
    return `<div class="subheading">G${i} · ${esc(group.name)}</div><div class="offset-grid">${fields}</div>`;
  }).join('');
}

function setupFields() {
  $('preset').innerHTML = Object.entries(presets).map(([id, value]) => `<option value="${id}">${value.label}</option>`).join('');
  $('groups').innerHTML = config.groups.map((_, i) => `<div class="group-edit">
    <label class="group-name">G${i}<input data-group="${i}" data-key="name" type="text" maxlength="28" aria-label="Group ID G${i}"></label>
    <div class="field-grid">
      <label>Consumers<input data-group="${i}" data-key="before" type="number" min="0" max="8" aria-label="Consumers G${i} в начале"></label>
      <label>После смены<input data-group="${i}" data-key="after" type="number" min="0" max="8" aria-label="Consumers G${i} после смены"></label>
    </div>
    <label class="sr" for="subscription-${i}">Подписка G${i}</label><div class="select-wrap"><select id="subscription-${i}" data-group="${i}" data-key="subscription">
      <option value="all">Все партиции</option><option value="even">Чётные партиции</option><option value="p0">Только P0</option>
    </select></div>
  </div>`).join('');
}

function fillFields() {
  for (const [id, [min, , scale=1]] of Object.entries(numberFields)) {
    $(id).value = Math.max(min, config[id]) / scale;
  }
  $('afterPartitions').min = config.partitions;
  $('restorePartition').max = config.afterPartitions - 1;
  $('changeEnabled').checked = config.changeAt >= 0;
  $('restoreEnabled').checked = config.restoreAt >= 0;
  $('changeAt').disabled = config.changeAt < 0;
  $('restoreAt').disabled = $('restoreGroup').disabled = $('restorePartition').disabled = $('restoreOffset').disabled = config.restoreAt < 0;
  for (const id of menuFields) $(id).value = config[id];
  for (const field of $('groups').querySelectorAll('[data-group]')) {
    field.value = config.groups[field.dataset.group][field.dataset.key];
  }
  $('restoreGroup').value = config.restoreGroup;
  $('scope').options[0].text = 'G0 · ' + config.groups[0].name;
  $('scope').options[1].text = 'G1 · ' + config.groups[1].name;
  renderOffsets();
}

function synchronize(event) {
  const el = event.target;
  if (el.dataset.offsetGroup !== undefined) {
    const { offsetGroup, offsetPartition } = el.dataset;
    const offsets = config.groups[offsetGroup].offsets;
    if (el.value === '') delete offsets[offsetPartition];
    else offsets[offsetPartition] = readNumber(el, [0, Number(el.max)]);
  } else if (el.dataset.group !== undefined) {
    const { group, key } = el.dataset;
    const next = key === 'name' ? el.value.trim() || `group-${group}` : el.type === 'number' ? readNumber(el, [0,8]) : el.value;
    config.groups[group][key] = next;
  } else if (el.id === 'changeEnabled') {
    config.changeAt = el.checked ? (Number($('changeAt').value) * 10 || 20) : -1;
  } else if (el.id === 'restoreEnabled') {
    config.restoreAt = el.checked ? (Number($('restoreAt').value) * 10 || 30) : -1;
  } else if (el.id === 'restoreGroup') {
    config.restoreGroup = Number(el.value);
  } else if (numberFields[el.id]) {
    config[el.id] = readNumber(el, numberFields[el.id]);
    config.afterPartitions = Math.max(config.partitions, config.afterPartitions);
    config.restorePartition = Math.min(config.afterPartitions - 1, config.restorePartition);
  } else if (menuFields.includes(el.id)) {
    config[el.id] = el.value;
  }
  if (['partitions','warm','keys'].includes(el.id)) {
    const limit = Array(config.partitions).fill(0);
    const seed = simulate({ ...config, rate: 0, burst: 0, changeAt: -1, restoreAt: -1,
      groups: config.groups.map(g => ({...g, before: 0, offsets: {}})) });
    for (let p = 0; p < config.partitions; p++) limit[p] = seed.logs[p].length;
    for (const group of config.groups) for (const p of Object.keys(group.offsets)) {
      if (Number(p) >= config.partitions) delete group.offsets[p];
      else group.offsets[p] = Math.min(limit[p], group.offsets[p]);
    }
  }
  rerun();
  if (el.dataset.offsetGroup !== undefined) {
    const replace = $('initial-offsets').querySelector(`[data-offset-group="${el.dataset.offsetGroup}"][data-offset-partition="${el.dataset.offsetPartition}"]`);
    if (document.activeElement === document.body) replace?.focus({ preventScroll: true });
  }
}

function metrics(frame) {
  const groups = groupIndices().map(i => frame.groups[i]);
  const sum = field => groups.reduce((total, group) => total + group[field], 0);
  const published = frame.lengths.reduce((a,b) => a+b,0);
  const counts = [
    ['Партиции', frame.partitions, `orders · ${published} записей`],
    ['Назначенные consumers', sum('assigned'), `Из ${sum('count')} подключённых · idle ${sum('idle')}`],
    ['В обработке', sum('busy'), `Параллелизм до ${sum('assigned')}`],
    ['Consumer lag', sum('lag'), `Окно replay · ${sum('window')}`]
  ];
  $('metrics').innerHTML = counts.map(([label, value, note]) => `<div class="metric"><span class="label">${label}</span><strong>${value}</strong><small>${note}</small></div>`).join('');
}

const W = 900;
const startX = 94;
const width = 781;
const x = time => startX + width * time / END;
const keyColor = ['#f6bc70','#92dbbf','#b49aff','#82bcff'];
const label = (x, y, copy, cls = '', attrs = '') => `<text class="${cls}" x="${x}" y="${y}" ${attrs}>${esc(copy)}</text>`;
const line = (x1, y1, x2, y2, color, style = '') => `<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" stroke="${color}" ${style}/>`;

function grid(bottom) {
  return [0, 50, 100, 150, 200].map(t =>
    line(x(t),34,x(t),bottom,'#344c6e') + label(x(t),22,`${t / 10} с`,'tick-label','text-anchor="middle"')
  ).join('');
}

function markers(bottom) {
  const pin = (tick, color) => tick < 0 ? '' : line(x(tick), 32, x(tick), bottom, color, 'stroke-dasharray="4 3" stroke-width="1.7"');
  const selectedLine = line(x(now), 31, x(now), bottom, '#edf5ff', 'stroke-width="1.6"');
  return pin(config.changeAt,'#ffcb82') + pin(config.restoreAt,'#c9acf9') + selectedLine
    + `<circle cx="${x(now)}" cy="31" r="3.4" fill="#edf5ff"/>`;
}

function laneDiagram(frame) {
  const lanes = [];
  for (const i of groupIndices()) {
    const g = config.groups[i];
    const count = Math.max(g.before, config.changeAt >= 0 ? g.after : 0);
    for (let c = 0; c < count; c++) lanes.push([i,c]);
  }
  const laneHeight = 33;
  const height = Math.max(121, lanes.length * laneHeight + 56);
  const bottom = height - 16;
  const rows = lanes.map(([g,c], idx) => {
    const y = 37 + laneHeight * idx;
    const worker = frame.groups[g].workers[c];
    const yMid = y + 19;
    const list = result.deliveries.filter(d => d.group === g && d.consumer === c);
    const execution = list.map(d => {
      const end = Math.min(d.interrupted ?? d.end, END);
      const len = Math.max(3, x(end) - x(d.start) - .7);
      const entry = d.entry;
      const status = d.interrupted !== undefined ? ' · прерван' : d.replay ? ' · replay' : '';
      const color = view === 'ordering' ? keyColor[route(entry.key, 4)]
        : d.interrupted !== undefined ? '#f3949b' : d.replay ? '#c1a7ff' : d.filtered ? '#9cb0c8'
        : now >= d.end ? '#76c8b0' : '#81aaff';
      const content = len > 61 ? `${entry.key} · P${entry.partition}@${entry.offset}` : len > 19 ? entry.key.slice(0,2) : '';
      return `<g data-message="${entry.id}" data-time="${d.start}" opacity="${d.start <= now ? 1 : .58}" style="cursor:pointer"><title>M${entry.id} · ${esc(entry.key)} · P${entry.partition}@${entry.offset}${status} · ${seconds(d.start)}–${seconds(end)}</title>
        <rect x="${x(d.start)}" y="${y+4}" width="${len}" height="22" rx="4" fill="${color}" ${selected === entry.id ? 'stroke="#fff" stroke-width="2"' : ''}/>
        ${content ? `<text x="${x(d.start)+len/2}" y="${y+19}" text-anchor="middle" style="fill:#172842;font-size:11px;font-weight:700;pointer-events:none">${esc(content)}</text>` : ''}
      </g>`;
    }).join('');
    const status = !worker ? 'оффлайн' : worker.partitions.length ? worker.partitions.map(p => `P${p}`).join('·') : 'idle';
    return `<rect x="9" y="${y}" width="873" height="29" rx="4" fill="${idx % 2 ? '#213653' : '#1c304d'}" opacity=".78"/>
      ${label(17,y+12,`G${g}.C${c}`)}${label(17,y+25,status.length > 8 ? status.slice(0,7) + '…' : status,'tick-label')}
      ${line(startX,yMid,W-25,yMid,'#425a7b')}${execution}`;
  }).join('');
  const empty = !lanes.length ? label(451,76,'В выбранной группе нет подключённых consumers.','','text-anchor="middle"') : '';
  return `<svg viewBox="0 0 ${W} ${height}" role="img" aria-label="Интервалы обработки по consumers">${grid(bottom)}${rows}${empty}${markers(bottom)}</svg>`;
}

function series(frame, field) {
  return groupIndices().reduce((total, i) => total + frame.groups[i][field], 0);
}

function trendDiagram() {
  const isLag = view === 'lag';
  const fields = isLag ? [
    ['lag','#84b4ff',f => series(f,'lag')], ['очередь','#80d9bc',f => series(f,'backlog')], ['окно replay','#ffcc83',f => series(f,'window')]
  ] : [
    ['публикации фаз','#84b4ff',f => f.phasePublished],
    ['публикации retry','#ffcc83',f => f.retryPublished], ['DLQ','#f49da5',f => f.dlq]
  ];
  const bounds = [45,166];
  const max = Math.max(1, ...result.frames.flatMap(frame => fields.map(([, , get]) => get(frame))));
  const y = value => bounds[1] - (bounds[1]-bounds[0]) * value / max;
  const axis = [0, .5, 1].map(z => line(startX,y(max*z),W-25,y(max*z),'#385273')
    + label(73,y(max*z)+4,num(max*z),'tick-label','text-anchor="end"')).join('');
  const paths = fields.map(([, color, get]) => {
    const path = result.frames.map((frame,i) => (i ? 'L' : 'M') + x(i).toFixed(1) + ',' + y(get(frame)).toFixed(1)).join(' ');
    return `<path d="${path}" stroke="${color}" fill="none" stroke-width="2"/><circle cx="${x(now)}" cy="${y(get(result.frames[now]))}" r="4" fill="${color}"/>`;
  }).join('');
  const legend = fields.map(([name, color, get], i) =>
    line(105+i*210,187,122+i*210,187,color,'stroke-width="3"') + label(130+i*210,191,`${name} · ${get(result.frames[now])}`)).join('');
  return `<svg viewBox="0 0 ${W} 205" role="img" aria-label="${isLag ? 'Зависимость lag от времени' : 'Фазы, retry и DLQ во времени'}">${grid(172)}${axis}${paths}${markers(172)}${legend}</svg>`;
}

function viewStats(frame) {
  const scopeMetrics = scope === 'all' ? frame : frame.groups[Number(scope)];
  let stats = `<span><strong>K / T / I</strong> · ${+scopeMetrics.keys} / ${+scopeMetrics.parallel} / ${+scopeMetrics.hasIdle}</span>`;
  if (view === 'recovery') {
    stats += `<span><strong>Retry</strong> ${frame.retry}</span><span><strong>DLQ</strong> ${frame.dlq}</span><span><strong>Replay</strong> ${series(frame,'replay')}</span>`;
  } else if (view === 'lag') {
    const active = groupIndices().map(i => frame.groups[i]).filter(g => g.assigned);
    const utilization = active.length ? active.reduce((a,b)=>a+b.utilization,0)/active.length : 0;
    stats += `<span><strong>Producer buffer</strong> ${frame.buffered}</span><span><strong>Utilization</strong> ${num(utilization,0)}% ${scope === 'all' ? 'средняя по группам' : ''}</span>`;
  } else {
    stats += view === 'execution' ? '<span><i class="dot replay"></i>Replay</span><span><i class="dot interrupted"></i>Прерывание</span>' : '<span>Буква — ключ · Pn@o — партиция и offset</span>';
  }
  if (config.changeAt >= 0) stats += `<span><i class="dot window"></i>Смена на ${seconds(config.changeAt)}</span>`;
  if (config.restoreAt >= 0) stats += `<span><i class="dot replay"></i>Restore на ${seconds(config.restoreAt)}</span>`;
  $('view-stats').innerHTML = stats;
}

function renderLog(frame) {
  const groups = groupIndices();
  const logMode = $('log-scope').value;
  const groupHeaders = groups.map(i => `<th scope="col">Владелец G${i}</th><th scope="col" title="Следующая после обработанной / сохранённый offset">Proc / commit</th>`).join('');
  const rows = frame.lengths.map((length, p) => {
    const first = frame.groups[groups[0]];
    const cursor = first.cursors[p];
    const cells = groups.map(i => {
      const c = frame.groups[i].cursors[p];
      return `<td class="owner">${c?.owner == null ? '—' : `C${c.owner}`}</td><td class="cursor">${shortOffset(c?.processingOffset)} / ${shortOffset(c?.committedOffset)}</td>`;
    }).join('');
    let from = Math.max(0, length - 13);
    if (logMode === 'head') from = 0;
    if (logMode === 'cursor') from = Math.max(0, Math.min((cursor?.committedOffset ?? 0)-3, length-13));
    const to = Math.min(length, from + 13);
    const running = cursor?.owner != null ? first.workers[cursor.owner]?.work : null;
    const buttons = result.logs[p].slice(from, to).map(entry => {
      const { offset, key, id } = entry;
      const state = !cursor || scope === 'all' ? 'waiting' : offset < cursor.committedOffset ? 'done' : offset < cursor.processingOffset ? 'window' : running?.entry.id === id ? 'live' : 'waiting';
      return `<button class="record ${state}" type="button" data-message="${id}" aria-pressed="${selected===id}" title="M${id} · P${p}@${offset} · ключ ${esc(key)}">@${offset}<span class="key">${esc(key)}</span></button>`;
    }).join('');
    return `<tr><th scope="row" class="partition-id">P${p}</th>${cells}<td class="cursor">${length}</td><td><div class="records">${from ? '<span>…</span>' : ''}${buttons || '<span class="empty">Пусто</span>'}${to < length ? '<span>…</span>' : ''}</div></td></tr>`;
  }).join('');
  $('log').innerHTML = `<table class="log-table"><thead><tr><th scope="col">Партиция</th>${groupHeaders}<th scope="col">Log end</th><th scope="col">Записи по offset</th></tr></thead><tbody>${rows}</tbody></table>`;
  document.querySelector('.log-legend').hidden = scope === 'all';
  const entry = selected === null ? null : result.logs.flat().find(e => e.id === selected);
  const panel = $('selection');
  panel.hidden = !entry;
  if (!entry) return;
  const attempts = result.deliveries.filter(d => d.entry.id === entry.id && d.start <= now);
  const last = attempts.map(d => `G${d.group}.C${d.consumer} · ${seconds(d.start)}${d.replay ? ' · replay' : ''}${d.interrupted !== undefined && d.interrupted <= now ? ' · прерывание' : ''}`);
  panel.innerHTML = `<p><strong>M${entry.id} · P${entry.partition}@${entry.offset}</strong> · ключ <code>${esc(entry.key)}</code> · публикация на ${seconds(entry.time)} · операция #${entry.operation}, фаза ${entry.phase}, попытка ${entry.attempt + 1}</p>
    <p>${last.length ? last.join(' / ') : 'Получений к текущему моменту нет.'}</p>`;
}

function renderEvents() {
  const mode = $('event-filter').value;
  const groups = groupIndices();
  const rows = result.events.filter(e => e.time <= now && (e.group === undefined || groups.includes(e.group))
      && (mode === 'all' || filters[mode].includes(e.kind) || (mode === 'recovery' && e.kind === 'publish' && (e.entry.cause === 'saga' || e.entry.cause === 'retry')))
      && (selected === null || e.entry?.id === selected))
    .slice(-70).reverse();
  $('events').innerHTML = rows.map(e =>
    `<div class="event"><button data-time="${e.time}" type="button">${seconds(e.time)}</button><span class="group">${e.group === undefined ? '—' : 'G'+e.group}</span>
      <span class="tag ${e.kind}">${eventNames[e.kind]}</span><span>${esc(e.description)}</span></div>`).join('')
    || '<p class="empty">На выбранном интервале нет подходящих событий.</p>';
}

function compare() {
  if (!baselineResult) { $('comparison').hidden = true; return; }
  $('comparison').hidden = false;
  const a = baselineResult.frames[now];
  const b = result.frames[now];
  const values = [
    ['Партиции', a.partitions, b.partitions], ['Назначено', series(a,'assigned'), series(b,'assigned')],
    ['Lag', series(a,'lag'), series(b,'lag')], ['Обработано', series(a,'processed'), series(b,'processed')],
    ['Replay', series(a,'replay'), series(b,'replay')], ['Отклонено старых commits', series(a,'rejected'), series(b,'rejected')],
    [scope === 'all' ? 'Макс. P99 E2E групп, мс' : 'P99 E2E, мс', Math.max(...groupIndices().map(i=>a.groups[i].latency)), Math.max(...groupIndices().map(i=>b.groups[i].latency))]
  ];
  const rows = values.map(([l, x, y]) => `<tr><th scope="row">${l}</th><td>${x}</td><td>${y}</td><td>${y-x>0 ? '+' : ''}${y-x}</td></tr>`).join('');
  $('comparison').innerHTML = `<table class="comparison-table"><thead><tr><th scope="col">На ${seconds(now)}</th><th scope="col">A · снимок</th><th scope="col">B · текущая</th><th scope="col">Δ B−A</th></tr></thead><tbody>${rows}</tbody></table>`;
}

function render() {
  if (imported) {
    const time=imported.times[now];
    $('scrubber').value=now;
    $('scrubber').setAttribute('aria-valuetext',milliseconds(time));
    $('prev').disabled=now===0;
    $('next').disabled=now===lastTick();
    importedView.render(time);
    return;
  }
  const frame = result.frames[now];
  $('clock').value = seconds(now);
  $('scrubber').value = now;
  $('scrubber').setAttribute('aria-valuetext', seconds(now));
  $('prev').disabled = now === 0;
  $('next').disabled = $('changeNow').disabled = now === END;
  $('perspective-copy').textContent = captions[view];
  metrics(frame);
  $('timeline').innerHTML = ['lag','recovery'].includes(view) ? trendDiagram() : laneDiagram(frame);
  renderLog(frame);
  viewStats(frame);
  renderEvents();
  compare();
}

function rerun() {
  stop();
  result = simulate(config);
  if (baseline) {
    const currentWorkload = Object.fromEntries(workloads.map(k => [k,config[k]]));
    baselineResult = simulate({ ...baseline, ...currentWorkload });
  }
  selected = null;
  fillFields();
  render();
}

function seek(value) {
  now = clamp(Number(value), 0, lastTick());
  render();
}

function stop() {
  clearInterval(timer);
  timer = null;
  $('play').textContent = '▶ Пуск';
}

function loadPreset(id) {
  config = preset(id);
  now = 0;
  selected = null;
  $('preset').value = id;
  rerun();
}

$('play').addEventListener('click', () => {
  if (timer) { stop(); return; }
  if (now === lastTick()) seek(0);
  $('play').textContent = 'Ⅱ Пауза';
  timer = setInterval(() => {
    seek(now+1);
    if (now === lastTick()) stop();
  }, TICK);
});
$('prev').addEventListener('click', () => { stop(); seek(now-1); });
$('next').addEventListener('click', () => { stop(); seek(now+1); });
$('rewind').addEventListener('click', () => { stop(); seek(0); });
$('scrubber').addEventListener('input', event => { stop(); seek(event.target.value); });
$('preset').addEventListener('change', event => loadPreset(event.target.value));
$('reset').addEventListener('click', () => {
  baseline = baselineResult = null;
  view = 'execution';
  scope = '0';
  $('scope').value = scope;
  $('log-scope').value = 'tail';
  $('event-filter').value = 'runtime';
  $('pin').textContent = 'Зафиксировать A';
  document.querySelectorAll('[data-view]').forEach(b => b.setAttribute('aria-pressed', b.dataset.view === view));
  loadPreset('rebalance');
});
$('config').addEventListener('change', synchronize);
$('changeNow').addEventListener('click', () => {
  config.changeAt = now + 1;
  now = config.changeAt;
  rerun();
});
$('scope').addEventListener('change', event => { scope = event.target.value; render(); });
$('log-scope').addEventListener('change', () => imported ? render() : renderLog(result.frames[now]));
$('event-filter').addEventListener('change', () => imported ? render() : renderEvents());
document.querySelector('.tabs').addEventListener('click', event => {
  const clicked = event.target.closest('[data-view]');
  if (!clicked) return;
  view = clicked.dataset.view;
  document.querySelectorAll('[data-view]').forEach(b => b.setAttribute('aria-pressed', b === clicked));
  render();
});

function inspect(event) {
  if(imported){ importedView.inspect(event); return; }
  const target = event.target.closest('[data-message]');
  if (!target) return;
  stop();
  const id = Number(target.dataset.message);
  selected = id === selected ? null : id;
  if (target.dataset.time) seek(target.dataset.time);
  else render();
  if (target.tagName === 'BUTTON') $('log').querySelector(`[data-message="${id}"]`)?.focus({ preventScroll: true });
}

$('timeline').addEventListener('click', inspect);
$('log').addEventListener('click', inspect);
$('events').addEventListener('click', event => {
  if(imported){ importedView.inspect(event); return; }
  const button = event.target.closest('[data-time]');
  if (button) { stop(); seek(button.dataset.time); }
});
$('pin').addEventListener('click', () => {
  baseline = baseline ? null : structuredClone(config);
  baselineResult = baseline ? result : null;
  $('pin').textContent = baseline ? 'Снять A' : 'Зафиксировать A';
  compare();
});

export function loadImported(request) {
  stop();
  // Build the new trace before replacing the visible run.
  const next=request ? buildImported(request) : null;
  imported=next;
  now=0;
  const importedMode=!!imported;
  $('import-panel').hidden=!importedMode;
  $('base-settings').hidden=importedMode;
  $('import-progress').hidden=!importedMode;
  document.querySelector('.display .tabs').hidden=importedMode;
  $('scope').parentElement.hidden=importedMode;
  document.querySelector('.compare').hidden=importedMode;
  $('guide').hidden=importedMode;
  document.querySelector('.log-legend').hidden=importedMode;
  document.querySelector('.log-card .section-header p').innerHTML=importedMode
    ? 'Выберите запись, чтобы увидеть её источник и трассу.' : originalLogCaption;
  $('scrubber').max=lastTick();
  $('simulation-total').textContent='/ '+(importedMode?milliseconds(imported.duration):'20,0 с');
  document.querySelector('.scale').innerHTML=Array.from({length:5},(_,i)=>
    '<span>'+(importedMode?milliseconds(Math.round(imported.duration*i/4)):(i*5)+' с')+'</span>').join('');
  $('event-filter').value=importedMode?'all':'runtime';
  if(importedMode)importedView.set(imported,structuredClone(request));
  render();
}
$('import-exit').addEventListener('click',()=>loadImported(null));

setupFields();
fillFields();
render();

loading.hidden = true;
document.getElementById('app-content').hidden = false;
