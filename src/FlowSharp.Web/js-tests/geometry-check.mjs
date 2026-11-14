// Runs the browser geometry on cases read from stdin (one JSON array of [function, ...numbers]) and prints one line of text per case.
// FlowSharp.Web.Tests runs the same cases through CanvasGeometry (C#) and compares the lines.
import { edgePath, fmt, inputAnchor, nodeHeight, outputAnchor, portY, timeAnchor, timeEdgePath, timeOnTop } from '../wwwroot/js/geometry.js';

let input = '';
for await (const chunk of process.stdin) input += chunk;
const lines = JSON.parse(input).map(([fn, ...a]) => {
  switch (fn) {
    case 'fmt': return fmt(a[0]);
    case 'portY': return fmt(portY(a[0]));
    case 'nodeHeight': return fmt(nodeHeight(a[0], a[1]));
    case 'output': return outputAnchor(a[0], a[1], a[2]).map(fmt).join(' ');
    case 'input': return inputAnchor(a[0], a[1], a[2]).map(fmt).join(' ');
    case 'path': return edgePath(a[0], a[1], a[2], a[3]);
    case 'time': {
      const [x, y, inputs, outputs, sourceY] = a;
      const top = timeOnTop(sourceY, y, inputs, outputs);
      const [ax, ay] = timeAnchor(x, y, inputs, outputs, top);
      return (top ? 'top ' : 'bottom ') + [ax, ay].map(fmt).join(' ') + ' ' + timeEdgePath(x - 120, sourceY, ax, ay, top);
    }
    default: throw new Error('unknown case ' + fn);
  }
});
process.stdout.write(lines.join('\n') + '\n');
