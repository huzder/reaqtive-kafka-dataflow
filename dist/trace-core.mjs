export function createTrace(title, source, note) {
  return { title, source, note, records: [], events: [], intervals: [], lanes: [], cursors: [], processes: [], duration: 0 };
}

export function finishTrace(trace, duration) {
  trace.events.sort((a,b)=>a.time-b.time);
  trace.duration = duration ?? Math.max(0, ...trace.events.map(e=>e.time));
  const stride = Math.max(1,Math.ceil(trace.duration / 250));
  trace.times = [...new Set([0,trace.duration,
    ...Array.from({length:Math.floor(trace.duration/stride)},(_,i)=>i*stride),
    ...trace.events.map(e=>e.time).filter(t=>t<=trace.duration),
    ...trace.intervals.flatMap(d=>[d.start,Math.min(d.end,trace.duration)])
  ])].sort((a,b)=>a-b);
  return trace;
}

