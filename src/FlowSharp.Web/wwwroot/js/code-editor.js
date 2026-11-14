// Monaco Editor in a dialog, for script code. Monaco is served from this application (wwwroot/lib/monaco, copied by copy-monaco.ps1): no CDN.
// .NET owns the text: it passes it in with open() and reads it back with getValue() when the user applies the dialog.
let monacoPromise;
const editors = new WeakMap();

/** Monaco language id for a FlowSharp script language: QBSharp is BASIC-like, PySharp is Python; MatSharp has no Monaco grammar. */
export function languageId(language) {
  switch ((language || '').toLowerCase()) {
    case 'qbsharp': case 'qbasic': case 'vb': return 'vb';
    case 'pysharp': case 'python': return 'python';
    case 'cssharp': case 'csharp': return 'csharp';
    case 'pssharp': case 'powershell': return 'powershell';
    default: return 'plaintext';
  }
}

// Disposing an editor cancels its pending background work; Monaco reports that as a rejected promise named "Canceled". It is not an error.
window.addEventListener('unhandledrejection', (e) => { if (e.reason?.name === 'Canceled' || e.reason?.message === 'Canceled') e.preventDefault(); });

function loadMonaco() {
  monacoPromise ??= new Promise((resolve, reject) => {
    const base = new URL('lib/monaco/vs', document.baseURI).href;
    const script = document.createElement('script');
    script.src = base + '/loader.js';
    script.onerror = () => { monacoPromise = undefined; reject(new Error('Monaco could not be loaded from ' + script.src)); };
    script.onload = () => {
      window.require.config({ paths: { vs: base } });
      // Workers must be same-origin: a tiny blob script imports the real worker.
      window.MonacoEnvironment = {
        getWorkerUrl: () => URL.createObjectURL(new Blob([`self.MonacoEnvironment={baseUrl:'${base}/../'};importScripts('${base}/base/worker/workerMain.js');`], { type: 'text/javascript' }))
      };
      window.require(['vs/editor/editor.main'], () => resolve(window.monaco), (e) => { monacoPromise = undefined; reject(e); });
    };
    document.head.appendChild(script);
  });
  return monacoPromise;
}

export async function open(host, text, language, readOnly, dotNet) {
  const monaco = await loadMonaco();
  dispose(host);
  const editor = monaco.editor.create(host, {
    value: text ?? '', language: languageId(language), theme: 'vs-dark', readOnly: !!readOnly,
    automaticLayout: true, minimap: { enabled: false }, fontSize: 13, tabSize: 4, scrollBeyondLastLine: false,
    renderWhitespace: 'selection', fontFamily: 'ui-monospace, "Cascadia Mono", Consolas, monospace'
  });
  // Ctrl+Enter applies; Esc closes. Monaco swallows keys, so they are bound here rather than on the dialog.
  editor.addCommand(monaco.KeyMod.CtrlCmd | monaco.KeyCode.Enter, () => dotNet.invokeMethodAsync('OnApplyKey'));
  editor.addCommand(monaco.KeyCode.Escape, () => dotNet.invokeMethodAsync('OnCancelKey'));
  editors.set(host, editor);
  editor.focus();
}

export function getValue(host) { return editors.get(host)?.getValue() ?? ''; }

export function dispose(host) {
  const editor = editors.get(host);
  if (!editor) return;
  editor.getModel()?.dispose();
  editor.dispose();
  editors.delete(host);
}
