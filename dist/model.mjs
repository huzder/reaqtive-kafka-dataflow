export const END = 200;
export const TICK = 100;

export const defaults = {
  partitions: 4, afterPartitions: 4, changeAt: 20, warm: 8, batch: 1, linger: 5,
  groups: [
    { name: 'orders-worker', before: 2, after: 3, subscription: 'all', offsets: {} },
    { name: 'audit', before: 0, after: 0, subscription: 'all', offsets: {} }
  ],
  commit: 12, duration: 12, timeout: 0, strategy: 'identity', workflow: 'plain',
  failure: 0, retries: 2, retryDelay: 10, rate: 3, burst: 0, keys: 'uniform',
  restoreAt: -1, restoreGroup: 0, restorePartition: 0, restoreOffset: 0
};

export const presets = {
  rebalance: { label: 'Ребаланс до commit', values: {} },
  sequence: { label: 'Один consumer', values: { changeAt: -1, commit: 0, rate: 2, groups: [{ before: 1, after: 1 }] } },
  idle: { label: 'Лишние consumers', values: { partitions: 2, afterPartitions: 2, changeAt: -1, groups: [{ before: 4, after: 4 }] } },
  replay: { label: 'Replay и skip', values: { commit: 0, changeAt: -1, rate: 1, restoreAt: 45, restoreOffset: 1, groups: [{ offsets: {0: 2} }] } },
  routing: { label: 'Расширение топика', values: { partitions: 2, afterPartitions: 3, changeAt: 14, keys: 'single', commit: 0, duration: 19, groups: [{ before: 3, after: 3 }] } },
  groups: { label: 'Две группы', values: { changeAt: 23, commit: 0, groups: [{ before: 2, after: 2 }, { before: 0, after: 2, offsets: {0: 2} }] } },
  hot: { label: 'Горячая партиция', values: { rate: 8, keys: 'hot', burst: 12, duration: 14, changeAt: -1, commit: 0, groups: [{ before: 4, after: 4 }] } },
  retry: { label: 'Saga, retry и DLQ', values: { warm: 4, rate: 1, duration: 4, failure: 3, workflow: 'saga', retryDelay: 12, changeAt: -1, commit: 2 } }
};

export function preset(id) {
  const { groups = [], ...values } = presets[id].values;
  return { ...structuredClone(defaults), ...values,
    groups: defaults.groups.map((g, i) => ({ ...structuredClone(g), ...structuredClone(groups[i] ?? {}) })) };
}

export function route(key, partitions) {
  let hash = 0;
  for (const ch of key) hash = (Math.imul(31, hash) + ch.codePointAt(0)) >>> 0;
  return hash % partitions;
}
