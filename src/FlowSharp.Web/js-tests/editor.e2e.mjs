// End-to-end check of the visual editor in a real browser (Edge/Chrome, headless), driven over the DevTools protocol with nothing but node's
// built-in fetch and WebSocket. It does what a person does (click, drag a node, drag a wire, press Delete, type in a field, wheel, Save, Run)
// and checks what is on the page and on disk after each step. It is a verification tool: run it with run-editor-e2e.ps1.
//
//   node editor.e2e.mjs --url http://localhost:5196 --edge <msedge.exe> --config <config root> --project <name> --shots <folder>
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const args = Object.fromEntries(process.argv.slice(2).reduce((acc, a, i, all) => (a.startsWith('--') ? [...acc, [a.slice(2), all[i + 1]]] : acc), []));
for (const key of ['url', 'edge', 'config', 'project', 'shots']) if (!args[key]) { console.error(`missing --${key}`); process.exit(2); }
fs.mkdirSync(args.shots, { recursive: true });
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const port = 9300 + Math.floor(Math.random() * 500);
const profile = fs.mkdtempSync(path.join(os.tmpdir(), 'flowsharp-e2e-'));

const edge = spawn(args.edge, [`--remote-debugging-port=${port}`, `--user-data-dir=${profile}`, '--headless=new', '--no-first-run', '--no-default-browser-check',
  '--disable-extensions', '--disable-gpu', '--hide-scrollbars', '--window-size=1500,950', 'about:blank'], { stdio: 'ignore' });
const cleanup = () => { try { edge.kill(); } catch { /* already gone */ } };
process.on('exit', cleanup);

async function until(fn, what, timeout = 15000) {
  const end = Date.now() + timeout;
  let last;
  while (Date.now() < end) { try { last = await fn(); if (last) return last; } catch (e) { last = e; } await sleep(100); }
  throw new Error(`timed out waiting for ${what}${last instanceof Error ? ': ' + last.message : ''}`);
}

await until(async () => (await fetch(`http://127.0.0.1:${port}/json/version`)).ok, 'the browser to start', 20000);
const target = await (await fetch(`http://127.0.0.1:${port}/json/new?about:blank`, { method: 'PUT' })).json();
const ws = new WebSocket(target.webSocketDebuggerUrl);
await new Promise((resolve, reject) => { ws.onopen = resolve; ws.onerror = () => reject(new Error('cannot connect to the browser')); });

let nextId = 1;
const pending = new Map();
const problems = [];
ws.onmessage = (message) => {
  const data = JSON.parse(message.data);
  if (data.id && pending.has(data.id)) { const { resolve, reject } = pending.get(data.id); pending.delete(data.id); data.error ? reject(new Error(data.error.message)) : resolve(data.result); return; }
  if (data.method === 'Runtime.exceptionThrown') problems.push('exception: ' + (data.params.exceptionDetails.exception?.description ?? data.params.exceptionDetails.text));
  if (data.method === 'Runtime.consoleAPICalled' && data.params.type === 'error') problems.push('console.error: ' + data.params.args.map((a) => a.value ?? a.description).join(' '));
  // blazor.web.js asks for a hot-reload settings file that only exists under 'dotnet watch'; a 404 for it is expected and harmless.
  if (data.method === 'Log.entryAdded' && data.params.entry.level === 'error' && !(data.params.entry.url ?? '').includes('hot-reload-settings')) problems.push('log: ' + data.params.entry.text + ' ' + (data.params.entry.url ?? ''));
  if (data.method === 'Network.loadingFailed' && !data.params.canceled) problems.push('network: ' + data.params.errorText);
};
const send = (method, params = {}) => new Promise((resolve, reject) => { const id = nextId++; pending.set(id, { resolve, reject }); ws.send(JSON.stringify({ id, method, params })); });
const evaluate = async (expression) => {
  const r = await send('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true });
  if (r.exceptionDetails) throw new Error('page script failed: ' + (r.exceptionDetails.exception?.description ?? r.exceptionDetails.text));
  return r.result.value;
};
for (const domain of ['Page', 'Runtime', 'Log', 'Network']) await send(`${domain}.enable`);
await send('Emulation.setDeviceMetricsOverride', { width: 1500, height: 950, deviceScaleFactor: 1, mobile: false });

// ---- helpers ------------------------------------------------------------------------------------------------------------------------
const box = (selector) => evaluate(`(() => { const e = document.querySelector(${JSON.stringify(selector)}); if (!e) return null; const r = e.getBoundingClientRect(); return { x: r.x, y: r.y, w: r.width, h: r.height, cx: r.x + r.width / 2, cy: r.y + r.height / 2 }; })()`);
const count = (selector) => evaluate(`document.querySelectorAll(${JSON.stringify(selector)}).length`);
const text = (selector) => evaluate(`document.querySelector(${JSON.stringify(selector)})?.textContent?.trim() ?? null`);
const mouse = (type, x, y, extra = {}) => send('Input.dispatchMouseEvent', { type, x, y, button: 'left', buttons: type === 'mouseReleased' ? 0 : 1, clickCount: 1, ...extra });
async function click(selector) {
  const b = await until(() => box(selector), `${selector} to exist`);
  await send('Input.dispatchMouseEvent', { type: 'mouseMoved', x: b.cx, y: b.cy });
  await mouse('mousePressed', b.cx, b.cy); await mouse('mouseReleased', b.cx, b.cy);
}
async function drag(from, to, steps = 12) {
  await send('Input.dispatchMouseEvent', { type: 'mouseMoved', x: from.x, y: from.y });
  await mouse('mousePressed', from.x, from.y);
  for (let i = 1; i <= steps; i++) await mouse('mouseMoved', from.x + ((to.x - from.x) * i) / steps, from.y + ((to.y - from.y) * i) / steps);
  await mouse('mouseReleased', to.x, to.y);
}
const key = async (name, code, vk) => { await send('Input.dispatchKeyEvent', { type: 'rawKeyDown', key: name, code, windowsVirtualKeyCode: vk }); await send('Input.dispatchKeyEvent', { type: 'keyUp', key: name, code, windowsVirtualKeyCode: vk }); };
const shot = async (name) => { const r = await send('Page.captureScreenshot', { format: 'png' }); fs.writeFileSync(path.join(args.shots, name + '.png'), Buffer.from(r.data, 'base64')); };
// Types into a field the way a person does: focus it, select its text, type, and leave the field (Tab), which fires the real change event.
async function typeInto(selector, value) {
  await click(selector);
  await send('Input.dispatchKeyEvent', { type: 'rawKeyDown', key: 'a', code: 'KeyA', windowsVirtualKeyCode: 65, modifiers: 2, commands: ['selectAll'] });
  await send('Input.dispatchKeyEvent', { type: 'keyUp', key: 'a', code: 'KeyA', windowsVirtualKeyCode: 65, modifiers: 2 });
  await send('Input.insertText', { text: value });
  await key('Tab', 'Tab', 9);
}
const nodeSel = (id) => `.node[data-node="${id}"]`;
const nodeNames = () => evaluate(`Array.from(document.querySelectorAll('.node:not(.include)')).map(n => n.dataset.node).sort()`);
const flowFile = path.join(args.config, 'projects', args.project, 'flow.yaml');

const results = [];
async function step(name, fn) {
  const before = problems.length;
  try {
    await fn();
    if (problems.length > before) throw new Error('the page reported: ' + problems.slice(before).join(' | '));
    results.push({ name, ok: true });
  } catch (error) {
    results.push({ name, ok: false, error: error.message });
    try { await shot('FAILED-' + name.replace(/\W+/g, '-')); } catch { /* the page may be gone */ }
  }
  console.log(`${results.at(-1).ok ? 'PASS' : 'FAIL'}  ${name}${results.at(-1).ok ? '' : '\n      ' + results.at(-1).error}`);
}

// ---- the scenario -------------------------------------------------------------------------------------------------------------------
await send('Page.navigate', { url: `${args.url}/editor/${args.project}` });
await until(() => evaluate(`document.querySelector('[data-world]')?.style.transform.includes('translate') ?? false`), 'the interactive editor to start (canvas script initialised)', 30000);
await sleep(300);

let initialYaml = '';
await step('the editor opens with the flow drawn and a palette', async () => {
  const names = await nodeNames();
  if (names.join() !== 'greet,result,source') throw new Error('nodes: ' + names.join());
  if ((await count('path.edge:not(.temp)')) !== 2) throw new Error('edges: ' + (await count('path.edge:not(.temp)')));
  if ((await count('[data-node-type]')) !== 14) throw new Error('palette items: ' + (await count('[data-node-type]')));
  if ((await count('.port')) !== 6) throw new Error('ports: ' + (await count('.port')));
  if ((await text('[data-zoom-label]')) !== '100%') throw new Error('zoom label ' + (await text('[data-zoom-label]')));
  await shot('01-open');
});

await step('clicking a node selects it and shows its properties', async () => {
  await click(`${nodeSel('greet')} .node-head`);
  await until(() => count(`${nodeSel('greet')}.selected`), 'the node to be selected');
  const id = await until(() => evaluate(`document.querySelector('.props input')?.value`), 'the properties panel');
  if (id !== 'greet') throw new Error('properties show ' + id);
  if (!(await evaluate(`!!Array.from(document.querySelectorAll('.props h3')).find(h => h.textContent === 'Node')`))) throw new Error('no Node heading');
  await shot('02-selected');
});

await step('dragging a node moves it, snapped to the grid, and marks the document unsaved', async () => {
  const start = await evaluate(`({ x: +document.querySelector('${nodeSel('greet')}').dataset.x, y: +document.querySelector('${nodeSel('greet')}').dataset.y })`);
  const b = await box(`${nodeSel('greet')} .node-head`);
  await drag({ x: b.cx, y: b.cy }, { x: b.cx + 123, y: b.cy + 87 });
  const want = { x: Math.round((start.x + 123) / 10) * 10, y: Math.round((start.y + 87) / 10) * 10 };
  await until(async () => (await evaluate(`document.querySelector('${nodeSel('greet')}').dataset.x`)) === String(want.x), 'the node to arrive at x=' + want.x);
  const y = await evaluate(`document.querySelector('${nodeSel('greet')}').dataset.y`);
  if (y !== String(want.y)) throw new Error(`y is ${y}, wanted ${want.y}`);
  await until(async () => (await text('.dirty')).includes('unsaved'), 'the unsaved marker (the server received the move)');
  // the edges follow the node: both edges touching it end on its anchors
  const d = await evaluate(`document.querySelector('path.edge[data-to-node="greet"]').getAttribute('d')`);
  if (!d.endsWith(`${want.x} ${want.y + 51}`)) throw new Error('the incoming edge does not end on the node: ' + d);
  await shot('03-dragged');
});

await step('the YAML tab shows the new position', async () => {
  await click('.tabs button:nth-child(2)');
  initialYaml = await until(() => evaluate(`document.querySelector('.yaml-box')?.value`), 'the YAML box');
  if (!/id: greet[\s\S]*?ui: \{x: 4\d0, y: 1\d0\}/.test(initialYaml)) throw new Error('no moved position for greet in:\n' + initialYaml);
  await click('.tabs button:nth-child(1)');
  await until(() => count('.flow-canvas'), 'the canvas to come back');
});

await step('clicking a palette item adds a node and selects it', async () => {
  await click('[data-node-type="debug"]');
  await until(async () => (await count('.node:not(.include)')) === 4, 'a fourth node');
  const names = await nodeNames();
  if (!names.includes('debug')) throw new Error('nodes: ' + names.join());
  await until(() => count(`${nodeSel('debug')}.selected`), 'the new node to be selected');
});

await step('dragging from an output port to an input port creates an edge', async () => {
  const from = await box(`${nodeSel('greet')} .port.out`);
  const to = await box(`${nodeSel('debug')} .port.in`);
  await drag({ x: from.cx, y: from.cy }, { x: to.cx, y: to.cy });
  await until(async () => (await count('path.edge:not(.temp)')) === 3, 'a third edge');
  const yaml = await (async () => { await click('.tabs button:nth-child(2)'); const v = await until(() => evaluate(`document.querySelector('.yaml-box')?.value`), 'yaml'); await click('.tabs button:nth-child(1)'); await until(() => count('.flow-canvas'), 'canvas'); return v; })();
  if (!/id: greet\.out--debug\.in/.test(yaml)) throw new Error('the new edge is not in the YAML:\n' + yaml);
  await shot('04-connected');
});

await step('a refused connection leaves everything as it was and says why', async () => {
  const from = await box(`${nodeSel('greet')} .port.out`);
  const to = await box(`${nodeSel('debug')} .port.in`);
  await drag({ x: from.cx, y: from.cy }, { x: to.cx, y: to.cy });          // already connected
  await until(async () => (await text('.editor-bar .error-text'))?.includes('already connected'), 'the explanation');
  if ((await count('path.edge:not(.temp)')) !== 3) throw new Error('an edge was added anyway');
});

await step('editing a property in the panel changes the node', async () => {
  await click(`${nodeSel('debug')} .node-head`);
  await until(() => count(`${nodeSel('debug')}.selected`), 'selection');
  await until(() => evaluate(`document.querySelector('.props input')?.value === 'debug'`), 'the panel for the debug node');
  await typeInto('.props label:nth-of-type(3) input', 'Greeting log');
  await until(async () => (await text(`${nodeSel('debug')} .node-label`)) === 'Greeting log', 'the label to change on the canvas');
});

await step('Edit script opens Monaco in a dialog; Apply writes the code, Cancel and Esc do not', async () => {
  await click(`${nodeSel('greet')} .node-head`);
  await until(() => evaluate(`document.querySelector('.props input')?.value === 'greet'`), 'the panel for the script node');
  const side = await count('.props textarea.code');
  if (side !== 1) throw new Error('only the YAML box should be a textarea in the panel, found ' + side);   // the code is no longer edited in the side panel
  await click('[data-edit-code]');
  await until(() => count('.modal .monaco-editor'), 'Monaco to load in the dialog', 30000);
  await until(() => evaluate(`window.monaco?.editor.getEditors()[0]?.getValue().includes('Hello')`), 'the script text in Monaco');
  const lang = await evaluate(`window.monaco.editor.getEditors()[0].getModel().getLanguageId()`);
  if (lang !== 'vb') throw new Error('QBSharp should use the vb grammar, got ' + lang);
  await shot('07-monaco');
  // Cancel: a typed change is dropped
  await click('.code-host .monaco-editor .view-lines');
  await send('Input.insertText', { text: "' dropped\n" });
  await click('.modal-foot button:not(.primary)');
  await until(async () => (await count('.modal')) === 0, 'the dialog to close');
  if ((await evaluate(`document.querySelector('[data-code-preview]').textContent`)).includes('dropped')) throw new Error('Cancel kept the change');
  // Apply: a typed change reaches the document
  await click('[data-edit-code]');
  await until(() => evaluate(`window.monaco?.editor.getEditors()[0]?.getValue().includes('Hello')`), 'Monaco again');
  await click('.code-host .monaco-editor .view-lines');
  await send('Input.insertText', { text: "' from monaco\n" });
  await click('.modal-foot button.primary');
  await until(async () => (await count('.modal')) === 0, 'the dialog to close after Apply');
  await until(async () => (await evaluate(`document.querySelector('[data-code-preview]').textContent`)).includes('from monaco'), 'the applied code in the preview');
  // Esc closes without applying (Monaco handles the key)
  await click('[data-edit-code]');
  await until(() => evaluate(`window.monaco?.editor.getEditors()[0]?.getValue().includes('from monaco')`), 'Monaco a third time');
  await click('.code-host .monaco-editor .view-lines');
  await key('Escape', 'Escape', 27);
  await until(async () => (await count('.modal')) === 0, 'Esc to close the dialog');
});
await step('Delete removes the selected node and the edge that touched it', async () => {
  await click(`${nodeSel('debug')} .node-head`);
  await key('Delete', 'Delete', 46);
  await until(async () => (await count('.node:not(.include)')) === 3, 'the node to disappear');
  if ((await count('path.edge:not(.temp)')) !== 2) throw new Error('edges: ' + (await count('path.edge:not(.temp)')));
});

await step('Undo brings it back and Redo removes it again', async () => {
  await click('.editor-bar button:nth-of-type(2)');                          // Undo
  await until(async () => (await count('.node:not(.include)')) === 4 && (await count('path.edge:not(.temp)')) === 3, 'the node and its edge to return');
  await click('.editor-bar button:nth-of-type(3)');                          // Redo
  await until(async () => (await count('.node:not(.include)')) === 3, 'the node to go again');
  await click('.editor-bar button:nth-of-type(2)');                          // back to the 4-node state for what follows
  await until(async () => (await count('.node:not(.include)')) === 4, 'the node to return');
});

await step('the mouse wheel zooms and Fit changes the view', async () => {
  const c = await box('.flow-canvas');
  await send('Input.dispatchMouseEvent', { type: 'mouseWheel', x: c.cx, y: c.cy, deltaX: 0, deltaY: -120 });
  await until(async () => (await text('[data-zoom-label]')) !== '100%', 'the zoom label to change');
  const zoomed = await text('[data-zoom-label]');
  if (!/^1\d\d%$/.test(zoomed)) throw new Error('zoom label ' + zoomed);
  await click('.canvas-tools button:nth-child(4)');                         // 100%
  await until(async () => (await text('[data-zoom-label]')) === '100%', 'back to 100%');
  await shot('05-zoom-reset');
});

await step('Save writes the file, keeps a backup of the old one and clears the unsaved marker', async () => {
  const before = fs.readFileSync(flowFile, 'utf8');
  await click('.editor-bar .primary');
  await until(async () => (await text('.dirty')) === '', 'the unsaved marker to clear');
  await until(async () => (await text('.editor-bar .muted'))?.includes('Saved'), 'the Saved message');
  const after = fs.readFileSync(flowFile, 'utf8');
  if (after === before) throw new Error('the file did not change');
  if (!/id: debug/.test(after) || !/ui:/.test(after)) throw new Error('the saved file lacks the new node or positions:\n' + after);
  const backups = path.join(args.config, 'backups');
  const files = fs.existsSync(backups) ? fs.readdirSync(backups) : [];
  if (files.length < 1) throw new Error('no backup in ' + backups);
  const original = fs.readFileSync(path.join(backups, files[0]), 'utf8');
  if (original !== before) throw new Error('the backup is not the previous content');
});

await step('Run on a simulated clock starts a session, steps advance it, Stop ends it', async () => {
  await click('.tabs button:nth-child(3)');
  await click('.run-tab .primary');
  await until(() => count('.state-running'), 'the session to be running');
  await click('.session .toolbar button:nth-of-type(2)');                   // advance by 1 s (buttons: 0.1, 1, 10, 60 after Pause)
  await until(async () => /messages\s*\d+/.test((await text('.session-head')) ?? '') && +(((await text('.session-head')) ?? '').match(/messages\s*(\d+)/)?.[1] ?? 0) >= 2, 'messages to be traced');
  const rows = await count('table.trace tbody tr');
  if (rows < 2) throw new Error('trace rows: ' + rows);
  const payloads = await evaluate(`Array.from(document.querySelectorAll('table.trace td.mono')).map(t => t.textContent).join(' ')`);
  if (!payloads.includes('Hello, FlowSharp!')) throw new Error('the trace does not show the greeting: ' + payloads);
  await shot('06-run');
  await click('.session .toolbar .danger');
  await until(async () => (await text('.run-tab .muted:last-child'))?.includes('Nothing is running') || (await count('.state-running')) === 0, 'the session to stop');
});

await step('a time-driven node has a time port on top and bottom; wiring an output to it makes a trigger edge', async () => {
  await click('.tabs button:nth-child(1)');
  await until(() => count('.flow-canvas'), 'the canvas');
  const before = await count('.node:not(.include)');
  await click('[data-node-type="pid"]');
  await until(async () => (await count('.node:not(.include)')) === before + 1, 'the PID node');
  const id = await evaluate(`document.querySelector('.node.selected')?.dataset.node`);
  if (!id) throw new Error('the new node is not selected');
  if ((await count(`${nodeSel(id)} .port.time`)) !== 2) throw new Error('a PID needs two time handles (top and bottom)');
  if ((await count(`${nodeSel('source')} .port.time`)) !== 0) throw new Error('an inject node has no time port');
  const from = await box(`${nodeSel('source')} .port.out`);
  const to = await box(`${nodeSel(id)} .port.time.top`);
  await drag({ x: from.cx, y: from.cy }, { x: to.cx, y: to.cy });
  await until(() => count('path.edge[data-to-port="time"]'), 'a trigger edge on the time port');
  // the edge ends exactly on a time handle of that node (top or bottom centre)
  const ends = await evaluate(`(() => { const e = document.querySelector('path.edge[data-to-port="time"]'); const n = document.querySelector('.node[data-node="${id}"]'); return { d: e.getAttribute('d'), x: +n.dataset.x, y: +n.dataset.y, h: n.offsetHeight }; })()`);
  const cx = ends.x + 90;
  if (!(ends.d.endsWith(`${cx} ${ends.y}`) || ends.d.endsWith(`${cx} ${ends.y + ends.h}`))) throw new Error('the edge does not end on a time handle: ' + ends.d + ' node ' + JSON.stringify(ends));
  await click('.tabs button:nth-child(2)');
  const yaml = await until(() => evaluate(`document.querySelector('.yaml-box')?.value`), 'the YAML');
  if (!/port: time/.test(yaml)) throw new Error('the trigger edge is not in the YAML:\n' + yaml);
  await click('.tabs button:nth-child(1)');
  await until(() => count('.flow-canvas'), 'the canvas again');
  await shot('08-time-port');
});
await step('the page reported no errors during the whole session', async () => { if (problems.length) throw new Error(problems.join('\n')); });

console.log('\n' + results.filter((r) => r.ok).length + ' of ' + results.length + ' steps passed.');
cleanup();
process.exit(results.every((r) => r.ok) ? 0 : 1);
