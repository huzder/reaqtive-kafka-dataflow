const $=id=>document.getElementById(id);
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
export const milliseconds=ms=>ms<1000?ms+' мс':(ms/1000).toLocaleString('ru-RU',{maximumFractionDigits:3})+' с';
const palettes={work:'#84b4ff',wait:'#ffcf8f',transfer:'#70d6ce',skip:'#9cacc5',replay:'#c1a7ff',failure:'#f3949b',compensation:'#dfacff'};

export function createImportedView({seek,rebuild}) {
  let trace,request,process='all',selected=null;
  const related=r=>process==='all'||!r.operation||r.operation===process;
  const cursorsAt=time=>{
    const map=new Map();
    for(const cursor of trace.cursors){
      const key=JSON.stringify([cursor.topic,cursor.partition,cursor.group]);
      if(!map.has(key))map.set(key,{...cursor,next:0});
      if(cursor.time<=time)map.set(key,cursor);
    }
    return [...map.values()];
  };
  function set(next,source) {
    trace=next;request=source;process='all';selected=null;
    $('import-title').textContent=trace.title;
    $('import-note').textContent=trace.note;
    $('import-source').href='#'+trace.source;
    $('import-source').textContent='Изменить в исходной вкладке';
    $('import-process-field').hidden=trace.processes.length===0;
    $('import-process').innerHTML='<option value="all">Все процессы</option>'+trace.processes.map(p=>`<option value="${esc(p.id)}">${esc(p.id)} · ${esc(p.key)}</option>`).join('');
    $('import-failure').hidden=source.kind!=='saga';
    if(source.kind==='saga'){
      const cfg=source.config;
      $('import-failure-phase').innerHTML='<option value="-1">Без сбоя</option>'+cfg.phases.map((p,i)=>`<option value="${i}">${esc(p.name)}</option>`).join('');
      $('import-failure-phase').value=cfg.failurePhase??-1;
      $('import-failure-mode').value=cfg.failureMode??'handler';
      $('import-failure-mode').querySelector('option[value="publication"]').disabled=cfg.variant==='inline';
      $('import-failure-count').value=(cfg.failureCount??1)>1?'all':'once';
      $('import-summary').textContent=cfg.phases.map((p,i)=>(i+1)+'. '+p.name+' · '+p.ms+' мс').join('\n')
        +'\n'+cfg.options.partitions+' партиций · commit '+cfg.options.commit+' · retry '+cfg.options.retry+' · бюджет '+cfg.options.budget;
    }else if(source.kind==='operators'){
      const cfg=source.config;
      $('import-summary').textContent='Оператор '+cfg.id+'\n'+(cfg.value!==undefined?'Параметр '+cfg.value+'\n':'')+'Поток '+(cfg.fixture==='bursts'?'всплески и паузы':'частый A, редкий B');
    }else $('import-summary').textContent='Два топика: до и после.\nОдинаковый вход и момент старта.\nНастройки и длительность взяты из выбранной проблемы.';
  }
  function draw(time) {
    const lanes=trace.lanes.filter(l=>trace.intervals.some(d=>d.lane===l.id&&related(d))||trace.events.some(e=>e.lane===l.id&&related(e)));
    const width=1040,left=195,right=1014,rowHeight=43,height=Math.max(130,50+lanes.length*rowHeight);
    const x=t=>left+(right-left)*t/trace.duration;
    const y=new Map(lanes.map((l,i)=>[l.id,48+i*rowHeight]));
    const grid=Array.from({length:5},(_,i)=>{
      const at=i*trace.duration/4;
      return `<line x1="${x(at)}" x2="${x(at)}" y1="29" y2="${height-10}" stroke="#3a5275"/><text x="${x(at)}" y="19" text-anchor="middle">${esc(milliseconds(Math.round(at)))}</text>`;
    }).join('');
    const rows=lanes.map(l=>`<text x="10" y="${y.get(l.id)+4}" class="import-lane">${esc(l.label)}</text><text x="10" y="${y.get(l.id)+19}" class="tick-label">${esc(l.detail??'')}</text><line x1="${left}" x2="${right}" y1="${y.get(l.id)}" y2="${y.get(l.id)}" stroke="#607592"/>`).join('');
    const intervals=trace.intervals.filter(related).map(d=>{
      if(!y.has(d.lane))return '';
      const w=Math.max(3,x(d.end)-x(d.start)),label=d.label??'';
      const color=palettes[d.status]??palettes.work;
      const selectedAttrs=d.record===selected?'stroke="#fff" stroke-width="2"':'';
      return `<g data-import-record="${esc(d.record??'')}" data-import-time="${d.start}" opacity="${d.start>time?'.48':'1'}">
        <title>${esc(d.operation??'')} · ${esc(label)} · ${esc(milliseconds(d.start))}–${esc(milliseconds(d.end))}</title>
        <rect x="${x(d.start)}" y="${y.get(d.lane)-10}" width="${w}" height="21" rx="3" fill="${color}" ${selectedAttrs}/>
        ${w>43?`<text x="${x(d.start)+w/2}" y="${y.get(d.lane)+5}" text-anchor="middle" class="import-block-text">${esc(label.slice(0,Math.floor(w/7)))}</text>`:''}
      </g>`;
    }).join('');
    const markers=trace.events.filter(e=>['publish','receive','skip','commit','retry','outbox','saga-complete','saga-failed'].includes(e.kind)&&related(e)&&y.has(e.lane)).map(e=>{
      const color=e.kind==='commit'?'#75dfb0':e.kind==='skip'?'#b2bdcc':'#f4d39f';
      return `<g data-import-record="${esc(e.record??'')}" data-import-time="${e.time}" opacity="${e.time>time?'.48':'1'}"><title>${esc(e.text)}</title><circle cx="${x(e.time)}" cy="${y.get(e.lane)+14}" r="3" fill="${color}"/></g>`;
    }).join('');
    return `<svg viewBox="0 0 ${width} ${height}" role="img" aria-label="Исполнение загруженного процесса">${grid}${rows}${intervals}${markers}<line x1="${x(time)}" x2="${x(time)}" y1="28" y2="${height-9}" stroke="#fff" stroke-width="1.5"/></svg>`;
  }
  function processProgress(time) {
    $('import-progress').hidden=!trace.saga&&!trace.operator;
    if(trace.operator){
      const run=trace.operator.run;
      const source=trace.records.find(r=>r.id===selected);
      const inputs=source
        ? run.input.filter(r=>source.id==='raw:'+r.offset||source.sources?.includes('raw:'+r.offset))
        : run.input;
      const received=inputs.filter(r=>r.time<=time);
      const resolved=received.filter(r=>run.verdicts[r.offset]?.time<=time);
      const output=trace.records.filter(r=>r.topic==='result'&&r.time<=time
        &&(!source||r.id===source.id||r.sources.includes(source.id)));
      const next=cursorsAt(time).find(c=>c.topic==='raw')?.next??0;
      const rows=[
        ['Получение · C0',received.length+' записей','phase-complete'],
        [trace.operator.config.id,received.length-resolved.length+' ожидают',received.length>resolved.length?'phase-start':'phase-complete'],
        ['Выдача · result',output.length+' записей','phase-complete'],
        ['Commit · raw','следующий offset '+next,'phase-complete']
      ];
      $('import-progress').innerHTML='<div class="import-process-row"><p>'
        +(source?'Выбрана '+esc(source.topic)+' · P'+source.partition+'@'+source.offset:'Проекция по ключам A и B')
        +'</p><div class="import-phase-list">'+rows.map(([name,text,status])=>
          '<div class="import-phase '+status+'"><strong>'+esc(name)+'</strong><span>'+esc(text)+'</span></div>'
        ).join('')+'</div></div>';
      return;
    }
    if(!trace.saga)return;
    $('import-progress').innerHTML=trace.processes.filter(p=>process==='all'||p.id===process).map(p=>{
      const events=trace.events.filter(e=>e.operation===p.id&&e.time<=time);
      const terminal=events.findLast(e=>['saga-complete','saga-failed'].includes(e.kind));
      const phases=trace.saga.phases.map((phase,i)=>{
        const stage=events.findLast(e=>e.phase===i&&['phase-start','phase-complete','phase-failure','compensate'].includes(e.kind));
        const status=stage?.kind??'waiting';
        const statuses={'phase-start':'В обработке','phase-complete':'Handler завершён','phase-failure':'Ошибка / retry',compensate:'Компенсирована',waiting:'Ожидает'};
        const first=trace.events.find(e=>e.operation===p.id&&e.phase===i&&e.kind==='phase-start');
        return `<button type="button" class="import-phase ${status}" data-import-time="${first?.time??p.arrival}"><strong>${esc(phase.name)}</strong><span>${statuses[status]}</span></button>`;
      }).join('');
      return `<div class="import-process-row"><p><strong>${esc(p.id)}</strong> · ${esc(p.key)}${terminal?terminal.kind==='saga-complete'?' · завершена':' · DLQ / компенсация':''}</p><div class="import-phase-list">${phases}</div></div>`;
    }).join('');
  }
  function metrics(time) {
    let values;
    if(trace.operator){
      const records=trace.records.filter(r=>r.time<=time);
      const cursor=cursorsAt(time).find(c=>c.topic==='raw')?.next??0;
      const pending=trace.operator.run.input.filter(r=>r.time<=time&&!(trace.operator.run.verdicts[r.offset]?.time<=time)).length;
      values=[['Получено',records.filter(r=>r.topic==='raw').length,'raw'],['Выдано',records.filter(r=>r.topic==='result').length,'result'],['Pending',pending,'По ключам A и B'],['Committed',cursor,'raw · projection']];
    }else if(trace.source==='streams'){
      const stats=['до','после'].map(topic=>{
        const reaqtive=trace.runs?.find(r=>r.topic===topic)?.run;
        if(reaqtive){
          const group=reaqtive.frames[Math.min(200,Math.floor(time/100))].groups[0];
          return {lag:group.lag,processed:group.processed};
        }
        const logEnd=trace.records.filter(r=>r.topic===topic&&r.time<=time).length;
        const committed=cursorsAt(time).filter(c=>c.topic===topic).reduce((n,c)=>n+c.next,0);
        return {lag:logEnd-committed,processed:committed};
      });
      values=[['Lag · до',stats[0].lag,'По committed'],['Lag · после',stats[1].lag,'По committed'],['Завершено · до',stats[0].processed,'Общий вход'],['Завершено · после',stats[1].processed,'Общий вход']];
    }else{
      const done=trace.events.filter(e=>e.kind==='saga-complete'&&e.time<=time&&related(e)).length;
      const active=trace.intervals.filter(d=>d.start<=time&&d.end>time&&d.status!=='wait'&&related(d)).length;
      values=[['Фаз в цепочке',trace.saga.phases.length,trace.title],['Саг завершено',done,'Из '+(process==='all'?3:1)],['В обработке',active,'Активные handlers / publish'],['Топиков',new Set(trace.records.filter(r=>r.time<=time).map(r=>r.topic)).size,'Физические логи']];
    }
    $('metrics').innerHTML=values.map(([name,value,note])=>`<div class="metric"><span class="label">${esc(name)}</span><strong>${value}</strong><small>${esc(note)}</small></div>`).join('');
  }
  function logs(time) {
    const cursors=cursorsAt(time);
    const topics=[...new Set(trace.records.map(r=>r.topic))];
    const html=topics.map(topic=>{
      const partitions=[...new Set(trace.records.filter(r=>r.topic===topic).map(r=>r.partition))].sort((a,b)=>a-b);
      const rows=partitions.map(partition=>{
        const all=trace.records.filter(r=>r.topic===topic&&r.partition===partition&&r.time<=time);
        const offsets=cursors.filter(c=>c.topic===topic&&c.partition===partition);
        const cursor=offsets.length?Math.min(...offsets.map(c=>c.next)):0;
        const mode=$('log-scope').value;
        const from=mode==='head'?0:mode==='cursor'?Math.max(0,cursor-3):Math.max(0,all.length-8);
        const buttons=all.slice(from,from+8).map(r=>{
          const complete=offsets.length&&r.offset<cursor;
          const className=complete?'done':trace.intervals.some(d=>d.record===r.id&&d.start<=time&&d.end>time)?'live':'waiting';
          return `<button class="record ${className}" data-import-record="${esc(r.id)}" aria-pressed="${selected===r.id}" title="${esc(r.label)} · ${esc(r.operation??r.key)}">@${r.offset} ${esc(r.label.slice(0,16))}</button>`;
        }).join('');
        return `<tr><th scope="row">P${partition}</th><td>${esc(offsets.map(c=>c.group+' = '+c.next).join(' · ')||'—')}</td><td>${all.length}</td><td><div class="records">${buttons||'Пусто'}</div></td></tr>`;
      }).join('');
      return `<h3 class="import-topic">${esc(topic)}</h3><table class="log-table"><thead><tr><th scope="col">Партиция</th><th scope="col">Committed по группе</th><th scope="col">Log end</th><th scope="col">Записи</th></tr></thead><tbody>${rows}</tbody></table>`;
    }).join('');
    $('log').innerHTML=html;
    const record=trace.records.find(r=>r.id===selected);
    $('selection').hidden=!record;
    if(record){
      const sources=record.sources?.map(id=>{
        const row=trace.records.find(r=>r.id===id);
        return row?row.topic+' · P'+row.partition+'@'+row.offset:id;
      }).join(', ');
      $('selection').textContent=record.topic+' · P'+record.partition+'@'+record.offset+' · '+record.key+' · '+record.label
        +(record.operation?' · '+record.operation:'')+(sources?' ← '+sources:'');
    }
  }
  function events(time) {
    const filter=$('event-filter').value;
    const categories={runtime:['receive','commit','complete','phase-start','phase-complete','phase-failure','skip','retry','replay','rejected','compensate','saga-complete','saga-failed'],
      config:['config','setup','assignment','restore','outbox','admission'],producer:['publish','input','flush','prepared'],recovery:['retry','phase-failure','compensate','replay','saga-failed','prepared']};
    const rows=trace.events.filter(e=>e.time<=time&&related(e)&&(selected===null||e.record===selected)
      &&(filter==='all'||categories[filter]?.includes(e.kind))).slice(-90).reverse();
    $('events').innerHTML=rows.map(e=>`<div class="import-event"><button type="button" data-import-time="${e.time}">${esc(milliseconds(e.time))}</button><span>${esc(e.kind)}</span><p>${esc(e.text)}</p></div>`).join('')||'<p class="empty">Событий к этому моменту нет.</p>';
  }
  function render(time) {
    $('clock').value=milliseconds(time);
    $('perspective-copy').textContent=trace.title;
    $('timeline').innerHTML=draw(time);
    $('view-stats').innerHTML='<span><i class="dot live"></i>Handler</span><span><i class="dot window"></i>Ожидание</span><span><i class="dot done"></i>Commit</span><span>Выберите запись или блок для трассы</span>';
    processProgress(time);metrics(time);logs(time);events(time);
  }
  function inspect(event) {
    const target=event.target.closest('[data-import-record],[data-import-time]');
    if(!target)return;
    const id=target.dataset.importRecord;
    if(id)selected=selected===id?null:id;
    const time=target.dataset.importTime;
    seek(time===undefined?null:Number(time));
  }
  $('import-process').addEventListener('change',()=>{process=$('import-process').value;selected=null;seek(null);});
  $('import-failure').addEventListener('change',()=>{
    const config={...request.config,failurePhase:Number($('import-failure-phase').value),
      failureMode:$('import-failure-mode').value,
      failureCount:$('import-failure-count').value==='all'?request.config.options.budget+1:1};
    rebuild({...request,config});
  });
  $('import-progress').addEventListener('click',inspect);
  return {set,render,inspect};
}
