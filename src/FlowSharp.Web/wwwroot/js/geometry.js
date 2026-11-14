// Pure geometry of the flow canvas: no DOM here. It repeats FlowSharp.Editor.CanvasGeometry (C#) so an edge can follow a node while it is
// dragged in the browser; a test runs both implementations on the same inputs and requires identical text.
export const NodeWidth = 180;
export const HeaderHeight = 30;
export const PortSpacing = 22;
export const PortPadding = 10;

export const nodeHeight = (inputs, outputs) => HeaderHeight + PortPadding * 2 + Math.max(inputs, outputs, 1) * PortSpacing;

/** Vertical position of port `index`, from the top of the node. */
export const portY = (index) => HeaderHeight + PortPadding + index * PortSpacing + PortSpacing / 2;

export const outputAnchor = (x, y, index) => [x + NodeWidth, y + portY(index)];
export const inputAnchor = (x, y, index) => [x, y + portY(index)];

/** At most two decimals, no trailing zeros, never "-0": the same text as CanvasGeometry.Fmt, by the same steps (scale the magnitude by 100, round halves up, divide, restore the sign). */
export function fmt(value) {
  const scaled = Math.round(Math.abs(value) * 100);
  if (scaled === 0) return '0';
  return String(Math.sign(value) * scaled / 100);
}

/** A cubic curve leaving (x1, y1) to the right and entering (x2, y2) from the left. */
export function edgePath(x1, y1, x2, y2) {
  const control = Math.abs(x2 - x1) * 0.4 + 40;
  return `M ${fmt(x1)} ${fmt(y1)} C ${fmt(x1 + control)} ${fmt(y1)}, ${fmt(x2 - control)} ${fmt(y2)}, ${fmt(x2)} ${fmt(y2)}`;
}

/** The time handle of a node: top or bottom centre (the same port; an edge uses the one nearer to its source). */
export const timeAnchor = (x, y, inputs, outputs, top) => [x + NodeWidth / 2, top ? y : y + nodeHeight(inputs, outputs)];
export const timeOnTop = (sourceY, y, inputs, outputs) => sourceY <= y + nodeHeight(inputs, outputs) / 2;

/** A cubic curve leaving (x1, y1) to the right and entering a time handle (x2, y2) vertically, from above or from below. */
export function timeEdgePath(x1, y1, x2, y2, top) {
  const horizontal = Math.abs(x2 - x1) * 0.3 + 40;
  const vertical = Math.abs(y2 - y1) * 0.3 + 40;
  return `M ${fmt(x1)} ${fmt(y1)} C ${fmt(x1 + horizontal)} ${fmt(y1)}, ${fmt(x2)} ${fmt(top ? y2 - vertical : y2 + vertical)}, ${fmt(x2)} ${fmt(y2)}`;
}

export const snap = (value, grid = 10) => Math.round(value / grid) * grid;
