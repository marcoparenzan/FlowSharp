// Interaction for the flow canvas. Blazor draws the nodes and edges; this module only handles gestures (pan, zoom, drag a node, drag a wire,
// drop from the palette, Delete) and tells .NET what the user did. .NET owns the document: after each callback it re-renders the model.
// While a node is dragged its edges are redrawn here from the node's data-x / data-y so they follow the pointer without a server round trip.
import { edgePath, inputAnchor, outputAnchor, snap, timeAnchor, timeEdgePath, timeOnTop } from './geometry.js';

const instances = new WeakMap();
const NODE_MIME = 'application/x-flowsharp-node';
let paletteBound = false;

/** Palette items (outside the canvas) are native drag sources: they carry the node type. */
function bindPalette() {
  if (paletteBound) return;
  paletteBound = true;
  document.addEventListener('dragstart', (e) => {
    const item = e.target instanceof Element ? e.target.closest('[data-node-type]') : null;
    if (!item || !e.dataTransfer) return;
    e.dataTransfer.setData(NODE_MIME, item.dataset.nodeType);
    e.dataTransfer.effectAllowed = 'copy';
  });
}

export function init(root, dotNet, readOnly) {
  bindPalette();
  dispose(root);
  const world = root.querySelector('[data-world]');
  const state = { panX: 40, panY: 30, zoom: 1, mode: null, readOnly: !!readOnly, dotNet };
  instances.set(root, state);
  applyTransform(root, state);

  const worldPoint = (e) => {
    const box = root.getBoundingClientRect();
    return [(e.clientX - box.left - state.panX) / state.zoom, (e.clientY - box.top - state.panY) / state.zoom];
  };
  const nodeBox = (id) => {
    const el = world.querySelector(`.node[data-node="${CSS.escape(id)}"]`);
    return el ? { x: parseFloat(el.dataset.x), y: parseFloat(el.dataset.y), el } : null;
  };

  const onDown = (e) => {
    if (e.button !== 0) return;
    const target = e.target instanceof Element ? e.target : null;
    if (!target) return;
    if (target.closest('.canvas-tools')) return;   // the zoom buttons are the page's, not the canvas': capturing the pointer here would swallow their click
    root.focus({ preventScroll: true });
    const port = target.closest('.port.out');
    if (port && !state.readOnly) {
      const node = port.closest('.node');
      const [x, y] = worldPoint(e);
      const temp = document.createElementNS('http://www.w3.org/2000/svg', 'path');
      temp.setAttribute('class', 'edge temp');
      world.querySelector('svg.edges').appendChild(temp);
      state.mode = { kind: 'wire', node: node.dataset.node, port: port.dataset.port, index: parseInt(port.dataset.index, 10), temp, x, y };
      root.setPointerCapture(e.pointerId);
      e.preventDefault();
      return;
    }
    const nodeEl = target.closest('.node');
    if (nodeEl) {
      dotNet.invokeMethodAsync('OnSelected', 'node', nodeEl.dataset.node);
      if (!state.readOnly && !nodeEl.classList.contains('include')) {
        const [x, y] = worldPoint(e);
        state.mode = { kind: 'drag', id: nodeEl.dataset.node, startX: x, startY: y, nodeX: parseFloat(nodeEl.dataset.x), nodeY: parseFloat(nodeEl.dataset.y), moved: false };
        root.setPointerCapture(e.pointerId);
      }
      e.preventDefault();
      return;
    }
    const edgeEl = target.closest('[data-edge]');
    if (edgeEl) {
      dotNet.invokeMethodAsync('OnSelected', 'edge', edgeEl.dataset.edge);
      e.preventDefault();
      return;
    }
    dotNet.invokeMethodAsync('OnSelected', '', '');
    state.mode = { kind: 'pan', startX: e.clientX, startY: e.clientY, panX: state.panX, panY: state.panY };
    root.setPointerCapture(e.pointerId);
  };

  const onMove = (e) => {
    const mode = state.mode;
    if (!mode) return;
    if (mode.kind === 'pan') {
      state.panX = mode.panX + (e.clientX - mode.startX);
      state.panY = mode.panY + (e.clientY - mode.startY);
      applyTransform(root, state);
    } else if (mode.kind === 'drag') {
      const [x, y] = worldPoint(e);
      const box = nodeBox(mode.id);
      if (!box) return;
      const nx = snap(mode.nodeX + (x - mode.startX));
      const ny = snap(mode.nodeY + (y - mode.startY));
      if (nx !== box.x || ny !== box.y) mode.moved = true;
      box.el.style.left = nx + 'px';
      box.el.style.top = ny + 'px';
      box.el.dataset.x = String(nx);
      box.el.dataset.y = String(ny);
      redrawEdgesOf(world, mode.id);
    } else if (mode.kind === 'wire') {
      const [x, y] = worldPoint(e);
      const from = nodeBox(mode.node);
      if (!from) return;
      const [x1, y1] = outputAnchor(from.x, from.y, mode.index);
      mode.temp.setAttribute('d', edgePath(x1, y1, x, y));
      world.querySelectorAll('.port.target').forEach((p) => p.classList.remove('target'));
      const over = document.elementFromPoint(e.clientX, e.clientY)?.closest?.('.port.in, .port.time');
      if (over) over.classList.add('target');
    }
  };

  const onUp = (e) => {
    const mode = state.mode;
    state.mode = null;
    if (!mode) return;
    if (root.hasPointerCapture(e.pointerId)) root.releasePointerCapture(e.pointerId);
    if (mode.kind === 'drag' && mode.moved) {
      const box = nodeBox(mode.id);
      if (box) dotNet.invokeMethodAsync('OnNodeMoved', mode.id, box.x, box.y);
    } else if (mode.kind === 'wire') {
      mode.temp.remove();
      world.querySelectorAll('.port.target').forEach((p) => p.classList.remove('target'));
      const over = document.elementFromPoint(e.clientX, e.clientY)?.closest?.('.port.in, .port.time');
      const toNode = over?.closest('.node');
      if (over && toNode && !toNode.classList.contains('include')) {
        dotNet.invokeMethodAsync('OnEdgeCreated', mode.node, mode.port, toNode.dataset.node, over.dataset.port);
      }
    }
  };

  const onWheel = (e) => {
    e.preventDefault();
    const box = root.getBoundingClientRect();
    zoomAt(root, state, e.clientX - box.left, e.clientY - box.top, e.deltaY < 0 ? 1.1 : 1 / 1.1);
  };

  const onKey = (e) => {
    const typing = e.target instanceof Element && e.target.closest('input, textarea, select, [contenteditable]');
    if (typing) return;
    if (e.key === 'Delete' || e.key === 'Backspace') { dotNet.invokeMethodAsync('OnDeleteRequested'); e.preventDefault(); }
    else if (e.key === 'Escape' && state.mode?.kind === 'wire') { state.mode.temp.remove(); state.mode = null; }
  };

  const onDragOver = (e) => {
    if (state.readOnly || !e.dataTransfer || !Array.from(e.dataTransfer.types).includes(NODE_MIME)) return;
    e.preventDefault();
    e.dataTransfer.dropEffect = 'copy';
  };
  const onDrop = (e) => {
    if (state.readOnly || !e.dataTransfer) return;
    const type = e.dataTransfer.getData(NODE_MIME);
    if (!type) return;
    e.preventDefault();
    const [x, y] = worldPoint(e);
    dotNet.invokeMethodAsync('OnNodeDropped', type, snap(x - 90), snap(y - 20));
  };

  const listeners = [['pointerdown', onDown], ['pointermove', onMove], ['pointerup', onUp], ['pointercancel', onUp],
    ['wheel', onWheel, { passive: false }], ['keydown', onKey], ['dragover', onDragOver], ['drop', onDrop]];
  for (const [type, handler, options] of listeners) root.addEventListener(type, handler, options);
  state.dispose = () => { for (const [type, handler, options] of listeners) root.removeEventListener(type, handler, options); };
}

export function setReadOnly(root, readOnly) {
  const state = instances.get(root);
  if (state) state.readOnly = !!readOnly;
}

export function zoomBy(root, factor) {
  const state = instances.get(root);
  if (!state) return;
  const box = root.getBoundingClientRect();
  zoomAt(root, state, box.width / 2, box.height / 2, factor);
}

export function reset(root) {
  const state = instances.get(root);
  if (!state) return;
  state.panX = 40; state.panY = 30; state.zoom = 1;
  applyTransform(root, state);
}

/** Shows the whole flow: the zoom and offset that fit every node into the visible area. */
export function fit(root) {
  const state = instances.get(root);
  const world = root.querySelector('[data-world]');
  if (!state || !world) return;
  const nodes = Array.from(world.querySelectorAll('.node'));
  if (nodes.length === 0) return reset(root);
  let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
  for (const n of nodes) {
    const x = parseFloat(n.dataset.x), y = parseFloat(n.dataset.y);
    minX = Math.min(minX, x); minY = Math.min(minY, y);
    maxX = Math.max(maxX, x + n.offsetWidth); maxY = Math.max(maxY, y + n.offsetHeight);
  }
  const box = root.getBoundingClientRect();
  const margin = 40;
  const zoom = Math.max(0.25, Math.min(1.5, Math.min((box.width - 2 * margin) / (maxX - minX), (box.height - 2 * margin) / (maxY - minY))));
  state.zoom = zoom;
  state.panX = margin - minX * zoom + (box.width - 2 * margin - (maxX - minX) * zoom) / 2;
  state.panY = margin - minY * zoom + (box.height - 2 * margin - (maxY - minY) * zoom) / 2;
  applyTransform(root, state);
}

export function dispose(root) {
  const state = instances.get(root);
  if (!state) return;
  state.dispose?.();
  instances.delete(root);
}

function zoomAt(root, state, px, py, factor) {
  const zoom = Math.max(0.25, Math.min(2, state.zoom * factor));
  const k = zoom / state.zoom;
  state.panX = px - (px - state.panX) * k;
  state.panY = py - (py - state.panY) * k;
  state.zoom = zoom;
  applyTransform(root, state);
}

function applyTransform(root, state) {
  const world = root.querySelector('[data-world]');
  if (world) world.style.transform = `translate(${state.panX}px, ${state.panY}px) scale(${state.zoom})`;
  const label = root.querySelector('[data-zoom-label]');
  if (label) label.textContent = Math.round(state.zoom * 100) + '%';
}

/** Redraws every edge that touches `nodeId`, from the nodes' current data-x / data-y. */
function redrawEdgesOf(world, nodeId) {
  const nodeAt = (id) => {
    const el = world.querySelector(`.node[data-node="${CSS.escape(id)}"]`);
    return el ? [parseFloat(el.dataset.x), parseFloat(el.dataset.y), parseInt(el.dataset.inputs ?? '1', 10), parseInt(el.dataset.outputs ?? '1', 10)] : null;
  };
  for (const edge of world.querySelectorAll('path.edge[data-from-node]')) {
    if (edge.dataset.fromNode !== nodeId && edge.dataset.toNode !== nodeId) continue;
    const from = nodeAt(edge.dataset.fromNode), to = nodeAt(edge.dataset.toNode);
    if (!from || !to) continue;
    const [x1, y1] = outputAnchor(from[0], from[1], parseInt(edge.dataset.fromIndex, 10));
    let d;
    if (edge.dataset.toPort === 'time') {
      const top = timeOnTop(y1, to[1], to[2], to[3]);
      const [x2, y2] = timeAnchor(to[0], to[1], to[2], to[3], top);
      d = timeEdgePath(x1, y1, x2, y2, top);
    } else {
      const [x2, y2] = inputAnchor(to[0], to[1], parseInt(edge.dataset.toIndex, 10));
      d = edgePath(x1, y1, x2, y2);
    }
    for (const p of world.querySelectorAll(`[data-edge="${CSS.escape(edge.dataset.edge)}"]`)) p.setAttribute('d', d);
  }
}
