import { experiment, horizon, inspectOffsets, operators } from './operator-model.mjs';
import { openSimulation } from './simulator-link.mjs';

const $ = id => document.getElementById(id);
const rx = { id: 'debounce', values: Object.fromEntries(Object.entries(operators).map(([id, op]) => [id,op.param?.[4]])) };
const timeLabel = time => `${time.toLocaleString('ru-RU')} мс`;
const source = r => `P0@${r.offset}`;
const colors = { A:'#8cbdff', B:'#77dfb7' };
const decisions = { output:'Выдана', replace:'Замещена', rate:'Пропущена throttle', filter:'Пропущена filter' };
let result;

const frameCode = `// Один поток на (topic, partition, key).
// Clock: Tick приходит раньше Kafka-записи с тем же временем.
record Row(string Topic, int Partition, long Offset, string Key, int Value);
record Signal(long AtMs, Row? Row); // null = Tick
`;

function code(id, n) {
  if (id === 'map') return `record Row(string Topic, int Partition, long Offset, string Key, int Value);

static ISubscribable<Row> Project(ISubscribable<Row> source) =>
    source.Select(row => row with { Value = row.Value * ${n} });`;
  if (id === 'filter') return `record Row(string Topic, int Partition, long Offset, string Key, int Value);
record Decision(Row Source, bool Keep);

static ISubscribable<Decision> Decide(ISubscribable<Row> source) =>
    source.Select(row => new Decision(row, row.Value >= ${n}));

// Handler выдаёт Source при Keep. При false регистрирует пропуск.
// Только для ветки наблюдения: decisions.Where(x => x.Keep).`;
  if (id === 'scan') return `record Row(string Topic, int Partition, long Offset, string Key, int Value);
record Total(Row Source, long Sum);
record State(long Sum, Row? Source);

// Отдельная подписка для каждого (topic, partition, key).
static ISubscribable<Total> RunningSum(ISubscribable<Row> keyed) =>
    keyed.Scan(new State(0, null), (state, row) =>
    {
        var sum = state.Sum + row.Value;
        return new State(sum, row);
    }).Select(state => new Total(state.Source!, state.Sum));`;
  if (id === 'throttle') return frameCode + `
record Gate(long OpenAt, Row? Source, bool Keep);

static ISubscribable<Gate> ThrottleFirst(ISubscribable<Signal> keyed) =>
    keyed.Where(signal => signal.Row is not null)
        .Scan(new Gate(0, null, false), (gate, signal) =>
            signal.AtMs < gate.OpenAt
                ? new Gate(gate.OpenAt, signal.Row, false)
                : new Gate(signal.AtMs + ${n}, signal.Row, true));

// Keep=false подтверждает намеренный пропуск.`;
  if (id === 'debounce' || id === 'sample') {
    const debounce = id === 'debounce';
    return frameCode + `
record Slot(Row? Pending, long Due, Row? Output = null, Row? Skipped = null);

static ISubscribable<Slot> ${debounce ? 'Debounce' : 'Sample'}(ISubscribable<Signal> keyed) =>
    keyed.Scan(new Slot(null, 0), (slot, signal) =>
    {
        if (signal.Row is { } row)
            return new Slot(row, ${debounce ? `signal.AtMs + ${n}` : `(signal.AtMs / ${n} + 1) * ${n}`}, Skipped: slot.Pending);

        return slot.Pending is { } pending && signal.AtMs >= slot.Due
            ? new Slot(null, 0, Output: pending)
            : slot with { Output = null, Skipped = null };
    });

// Pending удерживает offset. Output и Skipped завершают исходную запись.`;
  }
  return frameCode + `
record Window(Row[] Pending, Row[] Closed);

static ISubscribable<Window> Windows(ISubscribable<Signal> keyed) =>
    keyed.Scan(new Window([], []), (state, signal) =>
    {
        if (signal.Row is { } row)
            return new Window([..state.Pending, row], []);

        return signal.AtMs % ${n} == 0
            ? new Window([], state.Pending)
            : state with { Closed = [] };
    }).Where(state => state.Closed.Length > 0);

// Для UI Tick идёт каждые 50 мс, а окно кратно 50 мс.
${id === 'buffer' ? '// Buffer: закрытый пакет содержит значения и все исходные offsets.'
    : `record Total(long Sum, Row[] Sources);
static ISubscribable<Total> Reduce(ISubscribable<Signal> keyed) =>
    Windows(keyed).Select(window =>
        new Total(window.Closed.Sum(row => (long)row.Value), window.Closed));`}`;
}

function chart(run, time) {
  const rows = [
    {title:'Kafka · A', y:58, list:run.input.filter(r=>r.key==='A'), input:true},
    {title:'Kafka · B', y:99, list:run.input.filter(r=>r.key==='B'), input:true},
    {title:'Выход · A', y:153, list:run.output.filter(r=>r.key==='A')},
    {title:'Выход · B', y:194, list:run.output.filter(r=>r.key==='B')}
  ];
  const start = 112;
  const x = t => start + 858 * t / horizon;
  const ticks = [0,500,1000,1500,2000,2500].map(t =>
    `<line x1="${x(t)}" x2="${x(t)}" y1="32" y2="218" stroke="#344e71"/><text x="${x(t)}" y="22" text-anchor="middle">${t} мс</text>`).join('');
  const window = ['buffer','reduce','sample'].includes(rx.id) ? rx.values[rx.id] : 0;
  const boundaries = window ? Array.from({length:Math.floor(horizon/window)},(_,i) =>
    `<line x1="${x((i+1)*window)}" x2="${x((i+1)*window)}" y1="32" y2="218" stroke="#91a8ca" stroke-dasharray="2 5" opacity=".75"/>`).join('') : '';
  const lanes = rows.map(row=>{
    const markers = row.list.map((r,i)=>{
      const data = Array.isArray(r.data) ? `[${r.data.join(', ')}]` : r.data;
      const from = row.input ? source(r) : r.offsets.map(o=>`P0@${o}`).join(', ');
      const compact = (row.list[i+1]?.time ?? Infinity) - r.time < 125;
      const textY = row.y + ((i%2 || !compact) ? -11 : 21);
      const dot = row.input
        ? `<circle cx="${x(r.time)}" cy="${row.y}" r="5.5" fill="${colors[r.key]}"/>`
        : `<rect x="${x(r.time)-5}" y="${row.y-5}" width="10" height="10" rx="2" fill="${colors[r.key]}"/>`;
      const visible = Array.isArray(r.data) ? `[${r.data.length}]` : data;
      return `<g opacity="${r.time > time ? .56 : 1}"><title>${r.key} · ${timeLabel(r.time)} · ${data} · ${from}</title>
        ${dot}<text x="${x(r.time)}" y="${textY}" text-anchor="middle" class="rx-value">${visible}</text></g>`;
    }).join('');
    return `<text x="12" y="${row.y+4}" class="rx-lane-label">${row.title}</text><path d="M${start} ${row.y}H977" stroke="#687f9e"/>${markers}`;
  }).join('');
  const cursor = x(time);
  return `<svg viewBox="0 0 995 228" role="img" aria-label="Marble-диаграмма входа и выхода по ключам A и B">
    ${ticks}${boundaries}${lanes}<line x1="${cursor}" x2="${cursor}" y1="29" y2="218" stroke="#fdd18b" stroke-width="1.5"/>
    <circle cx="${cursor}" cy="29" r="3" fill="#fdd18b"/></svg>`;
}

function snapshot() {
  const time = Number($('rx-time').value);
  const point = inspectOffsets(result,time);
  $('rx-time-label').value = timeLabel(time);
  $('rx-time').setAttribute('aria-valuetext',timeLabel(time));
  $('rx-diagram').innerHTML = chart(result,time);
  const pending = point.pending.map(source);
  const next = point.pending[0];
  const effect = next ? `Первая незавершённая запись <code>${source(next)}</code> (${next.key}).` : 'У всех пришедших записей есть исход.';
  $('rx-snapshot').innerHTML = `<div class="rx-offset"><span>Можно сохранить</span><strong>commit ${point.next}</strong></div>
    <div><p>${effect} ${point.following ? `За этой записью уже завершено ${point.following}, но cursor через неё не прыгает.` : ''}</p>
    <small>${pending.length ? 'Ожидают: ' + pending.join(', ') + '. ' : ''}Выдача в этой модели сразу считается надёжной.</small></div>`;
  const outputByOffset = new Map(result.output.flatMap(o=>o.offsets.map(offset=>[offset,o])));
  const rows = point.arrived.map(r=>{
    const verdict = result.verdicts[r.offset];
    const out = outputByOffset.get(r.offset);
    const payload = out ? (Array.isArray(out.data) ? `[${out.data.join(', ')}]` : out.data) : '';
    const detail = point.done(r) ? `${decisions[verdict.cause]} · ${timeLabel(verdict.time)}${out ? ` · ${payload}` : ''}` : 'Ожидает';
    return `<tr><th scope="row">${source(r)}</th><td>${r.key}</td><td>${r.data}</td><td>${timeLabel(r.time)}</td><td>${detail}</td></tr>`;
  }).join('');
  $('rx-table').innerHTML = rows ? `<table class="comparison-table"><thead><tr><th scope="col">Запись</th><th scope="col">Ключ</th><th scope="col">Значение</th><th scope="col">Приход</th><th scope="col">Исход к этому моменту</th></tr></thead><tbody>${rows}</tbody></table>` : '<p>К этому моменту входящих записей нет.</p>';
}

function render() {
  const op = operators[rx.id];
  const value = rx.values[rx.id];
  $('rx-title').textContent = op.title;
  $('rx-summary').textContent = op.summary;
  $('rx-control').hidden = !op.param;
  if (op.param) {
    const [label,min,max,step] = op.param;
    $('rx-param-label').textContent = label;
    Object.assign($('rx-param'),{ min,max,step,value });
  }
  $('rx-chart-note').textContent = (['buffer','reduce','sample'].includes(rx.id)
    ? 'Пунктир — граница окна [начало, конец). Вход ровно на границе попадает в следующее окно. '
    : rx.id === 'debounce' ? 'Сначала срабатывает таймер, затем обрабатывается приход с той же отметкой. ' : '')
    + (rx.id === 'buffer' ? 'Число в скобках — размер пакета. ' : '')
    + 'Сплошная вертикаль — момент проверки offset.';
  $('rx-context').textContent = 'Фрагмент проекции. Подписка, виртуальные часы, сохранение состояния и commit остаются в адаптере.';
  const classBody = code(rx.id,value).trim().replace(/^(record |static ISubscribable)/gm,'public $1');
  $('rx-code').textContent = '#nullable enable\nusing System.Linq;\nusing Reaqtive;\n\npublic static class Projection\n{\n'
    + classBody.split('\n').map(line=>line ? '    ' + line : '').join('\n') + '\n}';
  $('rx-caveat').textContent = op.caveat;
  $('rx-copy').textContent = 'Копировать код';
  result = experiment(rx.id,$('rx-fixture').value,value);
  snapshot();
}

$('rx-ops').innerHTML = Object.entries(operators).map(([id,op]) =>
  `<button type="button" class="button" data-op="${id}" aria-pressed="${id===rx.id}">${op.label}</button>`).join('');
$('rx-ops').addEventListener('click',event=>{
  const button = event.target.closest('[data-op]');
  if (!button) return;
  rx.id = button.dataset.op;
  for (const item of $('rx-ops').children) item.setAttribute('aria-pressed',item===button);
  render();
});
$('rx-fixture').addEventListener('change',render);
$('rx-param').addEventListener('change',()=>{
  const [,min,max,step] = operators[rx.id].param;
  const value = $('rx-param').valueAsNumber;
  rx.values[rx.id] = Number.isFinite(value) ? Math.max(min,Math.min(max,min+Math.round((value-min)/step)*step)) : rx.values[rx.id];
  render();
});
$('rx-time').addEventListener('input',snapshot);
$('rx-copy').addEventListener('click',async()=>{
  try {
    await navigator.clipboard.writeText($('rx-code').textContent);
    $('rx-copy').textContent = 'Скопировано';
  } catch {
    $('rx-copy').textContent = 'Выделите код для копирования';
  }
});
render();

$('rx-load').addEventListener('click',()=>openSimulation({
  kind:'operators',config:{id:rx.id,fixture:$('rx-fixture').value,value:rx.values[rx.id]}
},$('rx-load')));
