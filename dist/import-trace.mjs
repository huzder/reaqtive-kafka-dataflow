import { experiment, horizon, operators } from './operator-model.mjs';
import { simulate } from './runtime.mjs';
import { streamCases, queueExample } from './lab-cases.mjs';
import { sagaTrace } from './saga-trace.mjs';

import { createTrace, finishTrace } from './trace-core.mjs';

export function operatorTrace(config) {
  const { id, fixture, value } = config;
  const run = experiment(id,fixture,value);
  const trace = createTrace(operators[id].title,'operators',
    'Настройки и вход скопированы из вкладки операторов. Один consumer обрабатывает вход по порядку, pending и таймеры хранятся по ключу. Выдача в result сразу считается надёжной.');
  trace.lanes = [
    {id:'consumer',label:'raw · C0',detail:'Получение и решение'},
    {id:'pending-A',label:'Pending · A',detail:'Состояние и таймер'},
    {id:'pending-B',label:'Pending · B',detail:'Состояние и таймер'},
    {id:'output',label:'result',detail:'Публикация результата'}
  ];
  const inputIds = run.input.map(r=>`raw:${r.offset}`);
  for (const r of run.input) {
    const record = {id:inputIds[r.offset],topic:'raw',partition:0,offset:r.offset,time:r.time,key:r.key,label:String(r.data)};
    trace.records.push(record);
    trace.events.push({time:r.time,kind:'receive',text:`raw · P0@${r.offset} · ${r.key}=${r.data} получено`,record:record.id,lane:'consumer'});
    const decision = run.verdicts[r.offset];
    if (decision?.time > r.time || !decision) {
      trace.intervals.push({lane:'pending-'+r.key,start:r.time,end:decision?.time ?? horizon,
        label:`@${r.offset} · ${r.data}`,record:record.id,status:'wait'});
    }
    if (decision && decision.cause !== 'output') {
      trace.events.push({time:decision.time,kind:'skip',text:`raw · P0@${r.offset} · ${decision.cause==='replace'?'замещено новым значением':'пропущено предикатом'}`,record:record.id,lane:'consumer'});
    }
  }
  run.output.forEach((out,i)=>{
    const data = Array.isArray(out.data)?'['+out.data.join(', ')+']':String(out.data);
    const record = {id:`result:${i}`,topic:'result',partition:0,offset:i,time:out.time,key:out.key,label:data,
      sources:out.offsets.map(offset=>inputIds[offset])};
    trace.records.push(record);
    trace.events.push({time:out.time,kind:'publish',text:`result · P0@${i} · ${out.key}=${data} ← ${out.offsets.map(o=>'raw@'+o).join(', ')}`,
      lane:'output',record:record.id});
  });
  let previous = 0;
  for (const time of [...new Set(run.verdicts.filter(Boolean).map(v=>v.time))].sort((a,b)=>a-b)) {
    let next = 0;
    while (run.verdicts[next]?.time <= time) next++;
    if (next === previous) continue;
    trace.cursors.push({time,topic:'raw',partition:0,group:'projection',next});
    trace.events.push({time,kind:'commit',text:`projection · raw · commit ${previous} → ${next}`,lane:'consumer'});
    previous = next;
  }
  trace.operator = {config:structuredClone(config), run};
  return finishTrace(trace,horizon);
}

function appendReaqtive(trace,run,topic) {
  const id = entry => topic+':'+entry.id;
  for (const entry of run.logs.flat()) {
    const record = {...entry,id:id(entry),topic,time:entry.time*100,label:entry.key};
    trace.records.push(record);
  }
  const lanes = new Set();
  for (const delivery of run.deliveries) {
    const lane = `${topic} · G${delivery.group}.C${delivery.consumer}`;
    if (!lanes.has(lane)) {
      trace.lanes.push({id:lane,label:lane,detail:'Последовательный handler'});
      lanes.add(lane);
    }
    trace.intervals.push({lane,start:delivery.start*100,end:Math.min(delivery.interrupted??delivery.end,200)*100,
      label:`P${delivery.entry.partition}@${delivery.entry.offset}`,record:id(delivery.entry),
      status:delivery.interrupted!==undefined?'failure':delivery.replay?'replay':delivery.filtered?'skip':'work'});
  }
  for (const event of run.events) {
    trace.events.push({time:event.time*100,kind:event.kind,text:`${topic} · ${event.description}`,
      record:event.entry ? id(event.entry) : undefined,lane:topic,topic});
  }
  for (const frame of run.frames) for (const [index,g] of frame.groups.entries()) {
    for (const [p,cursor] of Object.entries(g.cursors)) {
      const prev = frame.time > 0 ? run.frames[frame.time-1].groups[index].cursors[p] : undefined;
      if (!prev || prev.committedOffset !== cursor.committedOffset) {
        trace.cursors.push({time:frame.time*100,topic,partition:Number(p),group:'G'+index,next:cursor.committedOffset});
      }
    }
  }
  trace.runs ??= [];
  trace.runs.push({topic,run});
}

function appendQueue(trace, kind, improved, topic) {
  const run = queueExample(kind,improved);
  // queueExample owns these events, so the imported run uses the same execution.
  for (const row of run.records) trace.records.push({...row,id:topic+':'+row.id,topic});
  for (const event of run.events) trace.events.push({...event,text:topic+' · '+event.text,
    record:event.record === undefined ? undefined : topic+':'+event.record,topic});
  for (const item of run.intervals) trace.intervals.push({...item,record:topic+':'+item.record,lane:topic+' · '+item.lane});
  for (const lane of run.lanes) trace.lanes.push({...lane,id:topic+' · '+lane.id,label:topic+' · '+lane.label});
  for (const cursor of run.cursors) trace.cursors.push({...cursor,topic});
  trace.queueRuns ??= [];
  trace.queueRuns.push({topic,run});
}

export function problemTrace(key) {
  const named = streamCases[key];
  const trace = createTrace(named.name,'streams',
    named.change+' '+named.lesson+' Топики «до» и «после» — два независимых прогона с одинаковым входом.');
  for (const [improved,topic] of [[false,'до'],[true,'после']]) {
    if (named.example) appendQueue(trace,named.example,improved,topic);
    else appendReaqtive(trace,simulate(improved?named.after:named.before),topic);
  }
  trace.case = key;
  return finishTrace(trace,20000);
}

export function buildImported(request) {
  if (request.kind === 'saga') return sagaTrace(request.config);
  if (request.kind === 'operators') return operatorTrace(request.config);
  return problemTrace(request.config.key);
}
