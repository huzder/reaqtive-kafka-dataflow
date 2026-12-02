import assert from 'node:assert/strict';
import { readFile, readdir } from 'node:fs/promises';
import { resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const components = fileURLToPath(new URL('../KafkaDataflow.Components/', import.meta.url));
const output = resolve(components, 'obj', process.argv[2] ?? 'Debug', 'net10.0', 'scenario-assets');
const tabs = (await readdir(resolve(components, 'Tabs'), { withFileTypes: true }))
  .filter(entry => entry.isDirectory());

let count = 0;
let tabCount = 0;
for (const tab of tabs) {
  const source = resolve(components, 'Tabs', tab.name);
  const files = await readdir(source);
  if (!files.includes('Tab.razor')) continue;
  const ids = files.filter(file => file.endsWith('.json')).map(file => file.slice(0, -5));
  assert.ok(ids.length > 0, tab.name);
  assert.deepEqual(files.filter(file => file.endsWith('.md')).map(file => file.slice(0, -3)).sort(), ids.sort());

  const module = await import(pathToFileURL(resolve(output, 'Tabs', tab.name, 'Tab.mjs')));
  const expected = await Promise.all(ids.map(async id => {
    const raw = JSON.parse(await readFile(resolve(source, id + '.json'), 'utf8'));
    const [heading, ...description] = (await readFile(resolve(source, id + '.md'), 'utf8')).trim().split('\n');
    return {
      id, order: raw.order, title: heading.slice(2).trim(),
      description: description.join('\n').trim(), settings: raw.settings
    };
  }));
  expected.sort((left, right) => left.order - right.order || (left.id < right.id ? -1 : 1));
  assert.deepEqual(module.scenarios, expected);
  assert.strictEqual(module.getScenarios(), module.scenarios);
  count += expected.length;
  tabCount++;
}
console.log(`PASS ${count} scenarios generated for ${tabCount} Razor tabs`);
