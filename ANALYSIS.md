# FlowSharp — Analysis

A Node-RED-equivalent flow engine on .NET 11 + Blazor Server. **A flow is one YAML file** holding the graph (nodes and wires), the parameters and the node scripts inline (QBSharp now, other languages later). Flows can include other YAML files.

## 1. Goals and non-goals

**Goals**
- One flow = one YAML file: `nodes` + `wires`, `params`, `connections`, inline `code`. Human-editable, diff-friendly, versioned (`schema: 1`).
- `include:` of other YAML files (shared connections, parameters, reusable node groups).
- Headless runtime and a Blazor Server + HTML + Tailwind CSS + JavaScript editor on top of the same runtime.
- Connectors in this order: **1 MQTT, 2 OPC UA**, then 3 HTTP, 4 Folder, 5 Azure Event Hubs Processor.
- Payloads JSON **or binary** (plus text).
- Configuration root: `D:\Configurations\FlowSharp`.

**Non-goals (v1)** — Node-RED palette/npm compatibility, multi-user auth, clustering, a sandbox for hostile scripts (QBSharp is *not* a sandbox), languages other than QBSharp (the model leaves room: `language:`).

## 2. Findings about QBSharp (docs, packages and quick `qbs` tests)

| Fact | Consequence |
|---|---|
| Feed: `QBSharp.Core 0.7.0-alpha.4` (**net10.0 only**), CLI `qbs 0.7.0-alpha.4`. | A net11 app can reference net10 libs. **Open point:** "net11 only" does not hold for QBSharp until its owner retargets it. |
| Embedding: `ScriptEngine` → `CreateSession(bindings)` → `EvaluateAsync`; async host functions are awaited; a session serializes executions. | One session per script node = one message at a time per node. |
| Step budget (1M default) resets per Execute/Evaluate. | **Good news for this model:** each message is one evaluation (a call of the node's `Run`), so the budget and timeout are naturally per message. (The earlier megascript loop would not have had this.) |
| **Tested:** top-level `Return` is a syntax error ("only valid inside a function or Sub"). | The host wraps the inline `code` as `Sub Run(msg) … End Sub`, parsed once, then invoked per message. |
| **Tested:** `x Is Nothing` is a syntax error; `x = Nothing` works; reading a **missing JSON key is an error** (`Missing data key`), also via `GetValue`. `Payload.Keys.Contains("k")` works. | Document the idiom (`If Not msg.Payload.Keys.Contains("k") Then`) and consider a helper `Has(obj, "k")` / `Get(obj, "k", default)` in our bindings. |
| JSON ↔ `DynamicRecord`/`List` (`Json.*`). `File.*` has 1 MiB cap and UTF-8 only. | JSON natural; binary through our `Bytes.*` on `byte[]`. |
| Not a sandbox; synchronous host functions cannot be aborted. | Scripts are trusted code; sink functions must be async + cancellable. |
| Unknown: can a script keep state between messages in the same session (globals outside `Run`)? Can host functions be called with script closures? | Spike. State is anyway offered via `Context` bindings. |

Checked by running `qbs` (parse and first runtime error only; no host exists yet): the wrapped scripts of `demo-plant` parse and stop at `Unknown name 'Param'`.

## 3. Solution layout

```
FlowSharp.slnx
src/
  FlowSharp.Core            FlowMessage, Payload, node/connection contracts, flow model (no I/O)
  FlowSharp.Flows           YAML loader: schema, include resolver, param/secret interpolation, validation
  FlowSharp.Runtime         Scheduler (mailboxes), connection manager, script host (QBSharp), context stores
  FlowSharp.Scripting.QBSharp   IScriptEngine adapter (future: other languages)
  FlowSharp.Connectors.Mqtt        (1) MQTTnet
  FlowSharp.Connectors.OpcUa       (2) OPCFoundation.NetStandard.Opc.Ua.Client
  FlowSharp.Connectors.Http        (3) Kestrel + HttpClient
  FlowSharp.Connectors.Folder      (4) FileSystemWatcher + polling
  FlowSharp.Connectors.EventHub    (5) EventHubs.Processor + Blob checkpoints
  FlowSharp.Web             Blazor Server editor + SignalR
  FlowSharp.Host            Headless worker
tests/  docs/ (README, USAGE with installation first, ARCHITECTURE, ROADMAP, OPENPOINTS)
```

All `net11.0`, MIT, output under `D:\Dev\BuildArtifacts`, packages to `D:\Dev\NuGetLocalFeed` with a new `x.y.z-net11-preview.n` per content change.

## 4. The flow file

Sample already created: `D:\Configurations\FlowSharp\projects\demo-plant\flow.yaml` (+ `connections.yaml`).

```yaml
schema: 1
name: demo-plant
include:
  - connections.yaml            # relative to this file
params: { scaleFactor: 1.8, offset: 32, writeNode: "ns=2;s=Plant.TemperatureF" }
nodes:
  - id: temp-in
    type: mqtt-in
    connection: broker1
    topic: plant/+/temperature
    decode: json                 # json | text | binary
    wires: [[scale]]
  - id: scale
    type: script
    language: qbsharp
    outputs: 2
    limits: { maxSteps: 100000, timeoutMs: 2000 }
    code: |
      If Not msg.Payload.Keys.Contains("value") Then
          Send(2, msg)
          Return
      End If
      Dim celsius = msg.Payload.value
      msg.Payload.valueF = celsius * Param.Get("scaleFactor", 1) + Param.Get("offset", 0)
      Send(1, msg)
    wires:
      - [publish, opc-write]      # output 1
      - [log-bad]                 # output 2
```

**Rules**
- `nodes[].wires` is a list per output port of target node ids (`[[a,b]]` = single output to a and b).
- **Parameters:** `params:` at flow level (and per include, see below). In scripts: `Param.Get("name", default)` — never text substitution into code (no injection). In non-script node fields: `${params.name}`; secrets and environment: `${env:NAME}`, `${secret:file-name}` — resolved at load, never written back, redacted in logs/UI.
- **Includes:** `include:` is a list of strings or objects `{ file, as, params }`:
  - merged keys: `connections`, `params`, `nodes` (and `include` recursively); paths relative to the including file; must stay under the flows root (no `..` escape); depth limit 8 and cycle detection;
  - collisions of ids/connection names are errors, unless the include has `as: ns`, which prefixes its node ids (`ns/id`) and local wires; the includer can wire into them (`wires: [[ns/entry]]`); the include's own `params` are defaults that `include.params` overrides;
  - an included file with `nodes` and no sources works as a reusable **sub-flow** (node with `type: include-entry`/`include-exit` markers — decide in the spike/Gate 1; v1 may restrict includes to connections/params/nodes merge only).
- **Inline code is the only place scripts live**; `code: !include scripts/x.bas` (optional file reference tag) is a later convenience, not v1 — keeps "one file = one flow".
- The editor writes the file back preserving comments where possible (round-trip YAML via YamlDotNet's node API; if comment preservation proves unreliable, say so and keep a `backups\` copy on every save).
- Layout data (node x/y) live under `ui:` in the same file (`ui: { temp-in: {x: 100, y: 80} }`), ignored by the runtime.

## 5. Runtime model

```csharp
public sealed class FlowMessage { string Id; string? Topic; Payload Payload; IDictionary<string,object?> Properties; /* hop trace */ }
public abstract record Payload;   // JsonPayload(JsonNode) | BinaryPayload(ReadOnlyMemory<byte>, string? ContentType) | TextPayload(string)

public interface INodeType { string Type {get;} NodeSchema Schema {get;} INode Create(NodeContext ctx); }
public interface INode : IAsyncDisposable { Task StartAsync(CancellationToken ct); Task OnMessageAsync(FlowMessage m, CancellationToken ct); }
public interface INodeContext { ValueTask SendAsync(int port, FlowMessage m); void Status(NodeStatus s); void Log(LogLevel l, string t);
                                IContextStore Flow {get;} IContextStore Global {get;} T GetConnection<T>(string name); }
public interface IScriptEngine { string Language {get;} IScriptNode Compile(string code, ScriptLimits limits, ScriptBindings b); }
```

- Each node has a bounded `Channel<FlowMessage>`; one message at a time per node; slow sinks apply backpressure (`dropOldest` | `block`, configurable).
- Messages are **cloned on fan-out** (binary buffers shared, never mutated in place); max-hops loop guard; `catch` mechanism for node errors; unhandled script errors never kill the host.
- Sources (`mqtt-in`, `opcua-subscribe`, `inject`, …) push via `SendAsync`; sinks consume; `script` nodes call `Send(port, msg)` zero..N times.
- Connections: shared, ref-counted, reconnect with exponential backoff + jitter, status to the UI.
- Delivery: in-memory, at-most-once between nodes, except Event Hub (checkpoint after the downstream path completes — at-least-once). A durable queue is post-v1.

## 6. Script bindings (QBSharp)

`msg` (Payload, Topic, Properties, Id, `Kind` = json/binary/text), `Send(port, msg)`, `NewMsg()`, `Clone(msg)`, `Has(obj,key)`, `Get(obj,key,default)`, `Json.*`, `Bytes.*` (base64/hex/text, Length/Slice/Concat, Read/Write Int16/32/64/Single/Double LE|BE, Crc16/Crc32, Gzip/Gunzip), `Param.Get`, `Context.Node/Flow/Global .Get/.Set`, `Log.*`, `Status(text)`.
Not exposed: `Ui`, process execution, raw network; `File/Directory` only within configured roots.
Per message: new `Run(msg)` call, step budget + timeout CTS from `limits:`, error → node status + `catch` output (`msg.Error`).

## 7. Connectors

| Connector | Nodes | Library | Key points |
|---|---|---|---|
| **1 MQTT** | `mqtt-in`, `mqtt-out`; connection type `mqtt` | MQTTnet | v3.1.1/v5, TLS/client cert, LWT, QoS, retain, auto-reconnect; payload decode per node (`binary` default). |
| **2 OPC UA** | `opcua-subscribe`, `opcua-read`, `opcua-write`, `opcua-browse`, `opcua-call`; connection `opcua` | OPC Foundation client | Keep-alive/reconnect, security policy/mode, certs in `pki\`, anonymous/user/cert; DataValue → `{value, quality, sourceTs, serverTs}`. |
| **3 HTTP** | `http-in`, `http-response`, `http-request` | Kestrel (own port) / HttpClient | Correlation by `http.replyId`; body by Content-Type; timeouts. |
| **4 Folder** | `folder-watch`, `folder-read`, `folder-write`, `folder-move` | FileSystemWatcher + rescan | Debounce, stable-file detection, watcher-loss recovery, confined roots, no reparse points. |
| **5 Event Hub** | `eventhub-processor`, optional `eventhub-send` | EventHubs.Processor + Blob checkpoints | Consumer group, checkpoint after handling, metadata in `Properties`, binary body default. |

Common nodes: `inject`, `debug`, `script`, `catch`, `status`, `comment`; `switch/change/split/join/delay` may be script templates.

## 8. Security

Scripts are trusted code of the flow author; editor on `localhost` by default (auth + HTTPS if exposed); secrets only as `${env:}`/`${secret:}` references, never written back by the editor; include paths confined to the flows root; redaction in logs/debug; file nodes confined to configured roots.

## 9. Blazor Server editor

Canvas (SVG wires + HTML nodes, JS module for drag/zoom/pan/wiring/undo) as an editor of the YAML model; property forms generated from node schemas; script nodes edited in Monaco (local copy, VB-like Monarch grammar) with QBSharp parse diagnostics (line/col mapped back to the YAML); raw YAML tab; **Test** pane (inject a json/hex event into one node, sinks mocked); SignalR debug/status sidebars (truncated, binary as hex+ASCII). Deploy = YAML schema validation + include resolution + parse every script → atomic write with backups → reload the flow. Includes are shown as collapsible groups; editing an included file edits that file.

## 10. Phases

1. **Spike:** `ScriptEngine` in a net11 console app: wrap `code` as `Sub Run(msg)`, call per message with JSON and binary (`byte[]`), measure latency/throughput, check globals/state between calls, cancellation, error recovery, async host function; load `demo-plant/flow.yaml` with the YAML loader and resolve the include.
2. **Core + Flows + Runtime:** model, loader, includes, interpolation, scheduler, context, tests.
3. **Connectors:** MQTT → OPC UA → HTTP → Folder → Event Hub (fakes + skippable integration tests).
4. **Web editor** (parallel after Core).
5. **Hardening:** limits, soak, reconnect, redaction, docs, pack to the feed.

## 11. Open points

1. QBSharp is net10.0; FlowSharp is net11-only → retarget QBSharp (owner's decision).
2. Include semantics for sub-flows (entry/exit markers) vs plain merge in v1.
3. YAML round-trip with comments from the editor.
4. `byte[]` in QBSharp (indexing, passing to host); cost of binary copies across the script boundary.
5. State between messages inside a script session; script closures to host.
6. Missing-key behaviour of `DynamicRecord` (error) → helpers `Has/Get`.
7. Event Hub emulator availability; durable queue (post v1); Node-RED JSON import (post v1).
8. Additional script languages (`language:` field) — post v1.
