import { route } from './model.mjs';
import { sagaDesign } from './lab-cases.mjs';
import { createTrace, finishTrace } from './trace-core.mjs';

export function sagaTrace(config) {
  const {phases,options,variant}=config;
  const design=sagaDesign(phases,options);
  const chosen=design.variants.find(v=>v.id===variant);
  const trace=createTrace(chosen.name,'saga',
    'Три саги: saga-42 и saga-43 используют order-42, saga-44 — order-99. Один последовательный consumer на партицию в каждой группе. Передача между фазами — 10 мс, retry — 200 мс, отложенный commit — 150 мс.'
    +(options.commit==='before'?' Для commit до publish подготовленное продолжение сохраняется в outbox.':''));
  trace.saga={config:structuredClone(config),phases};
  const processes=trace.processes=Array.from({length:3},(_,i)=>({
    id:'saga-'+(42+i),key:i<2?'order-42':'order-99',arrival:Math.round(i*design.total/3)
  }));
  const scheduled=[],workers=new Map(),logs=new Map(),progress=new Map();
  const finished=new Set(),waiting=new Set(),injected=new Map(),completed=new Map();
  let sequence=0,serial=0,clock=0;
  const schedule=(time,action)=>scheduled.push({time,action,seq:sequence++});
  const event=(kind,text,task,record,lane)=>trace.events.push({
    time:clock,kind,text,record:record?.id,operation:task?.operation,lane,
    phase:task?.phase,topic:record?.topic
  });
  const recordAddress=r=>r.topic+' · P'+r.partition+'@'+r.offset;
  const phaseTopic=p=>variant==='topics'?'phase.'+(p+1):variant==='orchestrator'?'commands.'+(p+1):'orders';
  const routingKey=task=>variant==='rekey'?task.operation+':'+(task.phase+1)
    :variant==='orchestrator'?task.operation:processes.find(p=>p.id===task.operation).key;
  const phaseName=task=>phases[task.phase].name;
  const cursorKey=(record,group)=>JSON.stringify([record.topic,record.partition,group]);

  function acknowledge(record,group) {
    const key=cursorKey(record,group);
    if(!progress.has(key))progress.set(key,{done:new Set(),next:0});
    const state=progress.get(key);
    state.done.add(record.offset);
    const previous=state.next;
    while(state.done.has(state.next))state.next++;
    if(previous===state.next)return;
    trace.cursors.push({time:clock,topic:record.topic,partition:record.partition,group,next:state.next});
    event('commit',group+' · '+record.topic+' · commit '+previous+' → '+state.next,record.task,record);
  }
  function commit(record,group) {
    if(options.commit==='deferred')schedule(clock+150,()=>acknowledge(record,group));
    else acknowledge(record,group);
  }

  function subscriptions(record) {
    if(record.role==='dead-letter')return [];
    if(record.role==='retry')return ['retry-dispatcher'];
    if(record.role==='compensation')return ['compensator'];
    if(record.role==='result')return ['orchestrator'];
    if(variant==='groups')return phases.map((_,i)=>'phase.'+(i+1)+'-workers');
    if(variant==='topics'||variant==='orchestrator')return ['phase.'+(record.task.phase+1)+'-workers'];
    return ['workflow'];
  }
  function append(topic,key,task,role='phase',sources=[]) {
    const partition=route(key,options.partitions);
    const logKey=JSON.stringify([topic,partition]);
    const log=logs.get(logKey)??[];
    const record={id:'saga-record-'+(++serial),topic,partition,offset:log.length,time:clock,key,
      label:(role==='result'?'Ответ · ':role==='retry'?'Retry · ':role==='compensation'?'Компенсация · ':'')+phaseName(task),
      operation:task.operation,phase:task.phase,task:{...task},role,sources};
    log.push(record);logs.set(logKey,log);trace.records.push(record);
    event('publish',recordAddress(record)+' · '+record.label,task,record);
    for(const group of subscriptions(record)){
      const id=group+' · P'+partition;
      if(!workers.has(id)){
        workers.set(id,{id,group,queue:[],busy:false});
        trace.lanes.push({id,label:group+' · C'+partition,detail:topic+' · P'+partition});
      }
      const worker=workers.get(id);
      worker.queue.push(record);
      dispatch(worker);
    }
    return record;
  }
  function release(worker) {
    worker.busy=false;
    dispatch(worker);
  }
  function interval(worker,record,start,end,label,status='work',phase=record.task.phase){
    trace.intervals.push({lane:worker.id,start,end,label,record:record.id,operation:record.operation,status,phase});
  }
  function dispatch(worker) {
    if(worker.busy||worker.queue.length===0)return;
    worker.busy=true;
    const record=worker.queue.shift();
    const task={...record.task};
    event('receive',worker.group+' получил '+recordAddress(record),task,record,worker.id);
    if(record.role==='retry'){
      interval(worker,record,clock,clock+200,'NotBefore · '+phaseName(task),'wait');
      schedule(clock+200,()=>{
        const next={...task,phase:variant==='inline'&&!task.publicationOnly?0:task.phase};
        append(phaseTopic(next.phase),routingKey(next),next,'phase',[record.id]);
        acknowledge(record,worker.group);
        release(worker);
      });
      return;
    }
    if(record.role==='compensation'){
      interval(worker,record,clock,clock+phases[task.phase].ms,'Компенсация · '+phaseName(task),'compensation');
      schedule(clock+phases[task.phase].ms,()=>{
        event('compensate','Компенсация завершена · '+phaseName(task),task,record,worker.id);
        acknowledge(record,worker.group);
        const left=task.compensations??[];
        if(left.length)append('compensations',processes.find(p=>p.id===task.operation).key,
          {...task,phase:left[0],compensations:left.slice(1)},'compensation',[record.id]);
        else terminate(task,'failed',record);
        release(worker);
      });
      return;
    }
    if(record.role==='result'){
      interval(worker,record,clock,clock+5,'Переход · '+phaseName(task));
      schedule(clock+5,()=>{
        nextPhase(task,record);
        commit(record,worker.group);
        release(worker);
      });
      return;
    }
    const filtered=variant==='groups'&&worker.group!=='phase.'+(task.phase+1)+'-workers';
    if(filtered){
      interval(worker,record,clock,clock+1,'Фильтр фазы','skip');
      schedule(clock+1,()=>{
        event('skip','Группа пропустила чужую фазу',task,record,worker.id);
        commit(record,worker.group);release(worker);
      });
      return;
    }
    execute(worker,record,task);
  }
  function shouldFail(task,kind){
    if(task.operation!=='saga-42'||task.phase!==config.failurePhase||config.failureMode!==kind)return false;
    const key=task.operation+':'+task.phase+':'+kind;
    const used=injected.get(key)??0;
    if(used>=(config.failureCount??1))return false;
    injected.set(key,used+1);
    return true;
  }
  function execute(worker,record,task) {
    if(task.publicationOnly){
      event('prepared','Повтор подготовленной публикации · '+phaseName(task),task,record,worker.id);
      handoff(worker,record,task);return;
    }
    const duration=phases[task.phase].ms;
    const start=clock;
    const failure=shouldFail(task,'handler');
    event('phase-start',phaseName(task)+' · попытка '+(task.attempt+1),task,record,worker.id);
    interval(worker,record,start,start+duration,phaseName(task),failure?'failure':'work',task.phase);
    schedule(start+duration,()=>{
      if(failure){retry(worker,record,task,'handler');return;}
      event('phase-complete',phaseName(task)+' · handler завершён',task,record,worker.id);
      if(!completed.has(task.operation))completed.set(task.operation,new Set());
      completed.get(task.operation).add(task.phase);
      if(variant==='inline'&&task.phase<phases.length-1){
        execute(worker,record,{...task,phase:task.phase+1});return;
      }
      if(variant!=='orchestrator'&&task.phase===phases.length-1){
        commit(record,worker.group);
        terminate(task,'success',record);
        release(worker);return;
      }
      handoff(worker,record,task);
    });
  }
  function handoff(worker,record,task) {
    if(options.commit==='before'){
      event('outbox','Продолжение сохранено в outbox',task,record,worker.id);
      acknowledge(record,worker.group);
    }
    const failure=shouldFail(task,'publication');
    interval(worker,record,clock,clock+10,'Publish · '+phaseName(task),failure?'failure':'transfer',task.phase);
    schedule(clock+10,()=>{
      if(failure){retry(worker,record,task,'publication');return;}
      if(variant==='orchestrator')append('results',task.operation,task,'result',[record.id]);
      else nextPhase(task,record);
      // The atomic setting places publication and offset in this same virtual event.
      if(options.commit!=='before')commit(record,worker.group);
      release(worker);
    });
  }
  function nextPhase(task,record) {
    if(task.phase===phases.length-1){terminate(task,'success',record);return;}
    const next={operation:task.operation,phase:task.phase+1,attempt:0};
    append(phaseTopic(next.phase),routingKey(next),next,'phase',[record.id]);
  }
  function retry(worker,record,task,cause) {
    event('phase-failure',phaseName(task)+' · '+(cause==='handler'?'ошибка handler':'ошибка publish'),task,record,worker.id);
    const retryAllowed=options.retry!=='dlq'&&task.attempt<options.budget;
    if(!retryAllowed){
      append('dlq',routingKey(task),task,'dead-letter',[record.id]);
      // DLQ is a terminal log. It is deliberately not assigned a business worker.
      commit(record,worker.group);
      const compensations=[...(completed.get(task.operation)??[])].filter(i=>phases[i].effect==='compensate').sort((a,b)=>b-a);
      if(compensations.length)append('compensations',processes.find(p=>p.id===task.operation).key,
        {...task,phase:compensations[0],compensations:compensations.slice(1)},'compensation',[record.id]);
      else terminate(task,'failed',record);
      release(worker);return;
    }
    const next={...task,attempt:task.attempt+1,publicationOnly:cause==='publication'&&options.retryScope==='publication'};
    if(options.retry==='inline'){
      interval(worker,record,clock,clock+200,'Inline retry · ожидание','wait',task.phase);
      event('retry','Inline retry удерживает consumer',task,record,worker.id);
      schedule(clock+200,()=>execute(worker,record,next));
    }else{
      append('retry',routingKey(task),next,'retry',[record.id]);
      event('retry','Ответственность передана в retry',task,record,worker.id);
      commit(record,worker.group);
      release(worker);
    }
  }
  function terminate(task,status,record) {
    if(finished.has(task.operation))return;
    finished.add(task.operation);
    event(status==='success'?'saga-complete':'saga-failed',
      task.operation+(status==='success'?' завершена':' остановлена после DLQ / компенсации'),task,record);
    for(const process of processes){
      if(waiting.has(process.id)&&process.key===processes.find(p=>p.id===task.operation).key){
        waiting.delete(process.id);admit(process);
      }
    }
  }
  function admit(process) {
    if(options.order){
      const previous=processes.find(p=>p.key===process.key&&processes.indexOf(p)<processes.indexOf(process)&&!finished.has(p.id));
      if(previous){
        waiting.add(process.id);
        event('admission',process.id+' ждёт завершения '+previous.id,{operation:process.id});
        return;
      }
    }
    if(process.arrival<clock){
      if(!trace.lanes.some(l=>l.id==='admission'))trace.lanes.push({id:'admission',label:'Admission',detail:'Порядок по бизнес-ключу'});
      trace.intervals.push({lane:'admission',start:process.arrival,end:clock,label:process.id+' · '+process.key,status:'wait',operation:process.id});
    }
    const task={operation:process.id,phase:0,attempt:0};
    append(phaseTopic(0),routingKey(task),task);
  }
  for(const process of processes)schedule(process.arrival,()=>admit(process));
  while(scheduled.length){
    scheduled.sort((a,b)=>a.time-b.time||a.seq-b.seq);
    const item=scheduled.shift();
    clock=item.time;
    item.action();
  }
  return finishTrace(trace,Math.max(200,clock+Math.round(design.total*.2)));
}
