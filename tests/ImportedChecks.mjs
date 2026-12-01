import assert from 'node:assert/strict';
import {sagaTrace} from '../dist/saga-trace.mjs';
import {operatorTrace} from '../dist/import-trace.mjs';
import {operators,experiment,inspectOffsets} from '../dist/operator-model.mjs';
import {queueExample} from '../dist/lab-cases.mjs';

const phases=[
  {name:'Reserve',ms:10,effect:'compensate'},
  {name:'Pay',ms:80,effect:'compensate'},
  {name:'Confirm',ms:10,effect:'external'}
];
const base={partitions:4,commit:'after',retry:'bounce',budget:2,order:false,retryScope:'phase'};
let scenarios=0;

for(const variant of ['inline','key','rekey','topics','groups','orchestrator']){
  for(const commit of ['before','after','atomic','deferred']){
    for(const retry of ['inline','bounce','dlq']){
      const config={variant,phases,options:{...base,commit,retry},failurePhase:1,failureMode:'handler',failureCount:1};
      const trace=sagaTrace(config);
      const success=trace.events.filter(e=>e.kind==='saga-complete');
      assert.equal(success.length,retry==='dlq'?2:3);
      for(const lane of trace.lanes){
        const intervals=trace.intervals.filter(d=>d.lane===lane.id).sort((a,b)=>a.start-b.start);
        for(let i=1;i<intervals.length;i++){
          assert.ok(intervals[i].start>=intervals[i-1].end,'Sequential consumer '+variant+' '+lane.id);
        }
      }
      const saved=new Map();
      for(const cursor of trace.cursors){
        const key=JSON.stringify([cursor.topic,cursor.partition,cursor.group]);
        assert.ok(cursor.next>=(saved.get(key)??0));
        assert.ok(cursor.next<=trace.records.filter(r=>r.topic===cursor.topic&&r.partition===cursor.partition&&r.time<=cursor.time).length);
        saved.set(key,cursor.next);
      }
      scenarios++;
    }
  }
}
const ordered=sagaTrace({variant:'rekey',phases,options:{...base,order:true},failurePhase:-1});
const end42=ordered.events.find(e=>e.operation==='saga-42'&&e.kind==='saga-complete').time;
const start43=ordered.events.find(e=>e.operation==='saga-43'&&e.kind==='phase-start').time;
assert.ok(start43>=end42,'Strict key ordering across sagas');
const smallest=sagaTrace({variant:'key',phases:[{name:'Single',ms:1,effect:'pure'}],options:{...base,order:true},failurePhase:-1});
assert.ok(smallest.events.find(e=>e.operation==='saga-43'&&e.kind==='phase-start').time
  >=smallest.events.find(e=>e.operation==='saga-42'&&e.kind==='saga-complete').time);
const longest=sagaTrace({variant:'topics',phases:Array.from({length:8},(_,i)=>({name:'Phase '+i,ms:60000,effect:'pure'})),options:base,failurePhase:-1});
assert.equal(longest.events.filter(e=>e.kind==='saga-complete').length,3);
const exhausted=sagaTrace({variant:'topics',phases,options:base,failurePhase:1,failureMode:'handler',failureCount:3});
assert.ok(exhausted.records.some(r=>r.topic==='dlq'));
assert.deepEqual(exhausted.events.filter(e=>e.operation==='saga-42'&&e.kind==='compensate').map(e=>e.phase),[0]);
const publication=sagaTrace({variant:'topics',phases,options:{...base,retryScope:'publication'},failurePhase:1,failureMode:'publication',failureCount:1});
assert.equal(publication.events.filter(e=>e.operation==='saga-42'&&e.phase===1&&e.kind==='phase-start').length,1);
assert.ok(publication.events.some(e=>e.kind==='prepared'));

for(const [id,op] of Object.entries(operators)){
  for(const fixture of ['bursts','continuous']){
    const config={id,fixture,value:op.param?.[4]};
    const trace=operatorTrace(config);
    const original=experiment(id,fixture,config.value);
    assert.equal(trace.records.filter(r=>r.topic==='result').length,original.output.length);
    for(const time of trace.times){
      const next=trace.cursors.filter(c=>c.time<=time).at(-1)?.next??0;
      assert.equal(next,inspectOffsets(original,time).next,'Operator commit matches source view '+id);
    }
    for(const record of trace.records.filter(r=>r.topic==='result')){
      assert.ok(record.sources.every(id=>trace.records.some(r=>r.id===id&&r.time<=record.time)));
    }
    scenarios++;
  }
}
const a=queueExample('buffer',false),b=queueExample('buffer',true);
assert.equal(a.metrics['Завершено всего'],b.metrics['Завершено всего']);
assert.equal(b.metrics['Пик локального буфера'],24);
assert.ok(b.events.some(e=>e.kind==='pause')&&b.events.some(e=>e.kind==='resume'));
for(const kind of ['hol','buffer','downstream']){
  for(const after of [false,true]){
    const run=queueExample(kind,after);
    assert.equal(run.records.length,kind==='hol'?12:160);
    assert.equal(run.cursors.at(-1)?.time<=20000,true);
  }
}
console.log('PASS '+scenarios+' imported traces · sequential workers, commit, retry, compensation, order, provenance');
