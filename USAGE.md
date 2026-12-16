# Usage

Development note: simulated event propagation now runs when AdvanceAsync or DrainAsync drives the scheduler, not on background node workers. Step A is verified; simulated Block queues are unbounded, DropOldest remains bounded and real-clock behavior is unchanged. No new YAML options or snapshot APIs are available.

## Installation

Prerequisites: Windows with .NET SDK 11, and `QBSharp.Core 0.7.0-net11-preview.3` in `D:\Dev\NuGetLocalFeed`. No global tools, brokers, Node.js or editor are required.

## Samples

[samples/README.md](samples/README.md) explains six runnable flows and how to run them (`dotnet run --project samples/Runner -c Release -- samples/projects/hello/flow.yaml`). The samples folder is laid out like a configuration, so `FLOWSHARP_CONFIG=<repo>\samples` lets the host `validate` them.

## Visual editor and dashboard (FlowSharp.Web)

One Blazor application, two modes (`FlowSharp:Mode`).

**Development: open a project, edit, run.**

```
dotnet run --project src/FlowSharp.Web
```

Open http://localhost:5180. Projects are folders `<ConfigRoot>/projects/<name>/flow.yaml` (ConfigRoot: `--FlowSharp:ConfigRoot=...`, or `FLOWSHARP_CONFIG`, or `D:\Configurations\FlowSharp`). Try it with a copy of `samples/projects/hello` as project `demo`.
Drag from an output port (right) to an input port (left) to connect; click a palette item to add a node; Delete removes the selection; undo/redo, zoom (wheel), Fit/Reset; the YAML tab shows and edits the whole file. Save writes `flow.yaml` and keeps the previous file in `backups/`; if the file changed on disk meanwhile, Save refuses. Run starts a session on a simulated (steppable) or real clock; the session panel shows state, trace and Pause/Resume/Step/Stop.
It only listens on loopback (it can write files and run scripts); `--FlowSharp:AllowRemote=true` lifts that, at your own risk: there is no authentication.

**Embedded: a fixed project on a device (Node-RED style).**

```
dotnet run --project src/FlowSharp.Web -- --FlowSharp:Mode=Embedded --FlowSharp:Project=demo --urls http://0.0.0.0:5180
```

The project starts with the application on the real clock. The page is a read-only dashboard (state, nodes, message trace); `/healthz` is 200 only while the session is Running (use it for systemd/Docker); `/api/status` is JSON. Payloads are hidden unless `--FlowSharp:ShowPayloads=true`; `--FlowSharp:AllowControl=true` adds Pause/Resume/Stop. There is no editor and no `/api/projects` in this mode.

Styling is Tailwind CSS v4. The source is `src/FlowSharp.Web/Styles/app.css`; `pwsh src/FlowSharp.Web/build-css.ps1` regenerates `wwwroot/css/app.css` (committed, so a normal build needs no node). Tailwind lives outside the repository: `cd D:\Dev\BuildArtifacts\tools\tailwind; npm i tailwindcss @tailwindcss/cli`.

Script code is edited in a dialog with Monaco Editor (**Edit script...** in the node panel; Ctrl+Enter applies, Esc cancels). Monaco is served from the application (`wwwroot/lib/monaco`, a 4 MB subset: editor, VB for QBSharp, Python, C#, PowerShell), never from a CDN. `pwsh src/FlowSharp.Web/copy-monaco.ps1` refreshes it from `D:\Dev\BuildArtifacts\tools\monaco` (`npm i monaco-editor@0.52.2`). MatSharp has no Monaco grammar and shows as plain text.

Browser check of the editor (needs Edge/Chrome, nothing is installed): `dotnet build src/FlowSharp.Web; pwsh src/FlowSharp.Web/js-tests/run-editor-e2e.ps1`.

## Numeric script steps (embedding library)

Use the optional FlowSharp.Scripting.CodeSharp project, targeting net11.0, with these packages in D:\Dev\NuGetLocalFeed: CodeSharp 0.1.0-net11-preview.1, PySharp.CodeSharp 0.1.0-net11-preview.2, MatSharp.CodeSharp 0.1.0-net11-preview.3, QBSharp.CodeSharp 0.7.0-net11-preview.3 and their interpreter dependencies. No global installation is required. The Host uses this factory: `validate` creates every `script-step` node to check its language, period, state and bindings, and `run` executes them on the real clock. Library users opt in with the embedding API below.

```yaml
schema: 2
nodes:
  - id: accumulator
    type: script-step
    language: pysharp
    inputs: [u]
    outputs: [out]
    periodMs: 100
    state: {total: 0.0}
    code: |
      total = total + u * dt
      out = total
```

MATLAB code for the same bindings is `total = total + u * dt; out = total;`. QBSharp can use the Python-shaped assignments shown above because total, u, dt and out are already bound; repeated Dim declarations are not required. Missing u reads zero. Only finite numeric scalar values are supported. For meaningful accumulation, inject or connect a numeric input to u.

```csharp
var scripts = new ScriptStepNodeFactory();
await using var runtime = new FlowRuntime(definition, eventScriptEngine, loggerFactory,
    clock: FlowClock.Simulated(DateTimeOffset.UnixEpoch),
    overrideFactory: scripts.Create);
await runtime.StartAsync();
await runtime.AdvanceByAsync(TimeSpan.FromSeconds(1));
```

The component owns its created language session; it is not shared with notebook kernels. `scripts.Capabilities("pysharp")` and `scripts.Capabilities("matsharp")` do not advertise Cancellation, so timeoutMs cannot stop a running script. maxSteps is not enforced by the bridge. Declared JSON state is authoritative; undeclared persistent workspace state is unsupported. See LANGUAGE.md for all contracts.

Validation: `dotnet test src/FlowSharp.Tests/FlowSharp.Tests.csproj --filter FullyQualifiedName~ScriptLoopTests` tests YAML-loaded native-equivalent PID loops with all three production adapters. Full Debug/Release suites currently each pass 510 tests with one known HTTPS skip. Generated fixtures/reports go to BuildArtifacts; no user configuration is modified.

## Writing flows: schema 2 and migration

New flows use `schema: 2`: nodes declare named ports (`inputs: [a, b]`, `outputs: [hot, cold]`) and every link is an explicit edge with its own id (`edges: [{ id: e1, from: src, to: { node: mix, port: a } }]`). See [LANGUAGE.md](LANGUAGE.md) for the rules and a complete example. Schema 1 files with `wires:` keep working.

To convert a schema 1 flow and all its included files:

```powershell
dotnet run --project src/FlowSharp.Host -c Release -- migrate path\to\flow.yaml
```

The path is relative to `<config>/projects` (default: the demo-plant flow). Each changed file is saved atomically with a backup of the old bytes in `<config>/backups`; the command reloads the flow and fails if the graph (the set of edge ids) changed. No credential is read. YAML comments are lost, as with every writer save. Run it on a copy first if you want to compare.

Task 2.6 security/protocol verification: `dotnet test src/FlowSharp.Mqtt.Tests/FlowSharp.Mqtt.Tests.csproj -c Release --filter "FullyQualifiedName~Connect_options_observed_on_wire|FullyQualifiedName~Lwt_from_actual_adapter|FullyQualifiedName~Tls_|FullyQualifiedName~Rejected_connect_subscribe"`. These ten cases start temporary MQTTnet brokers on loopback and generate temporary test certificates; no broker installation or certificate trust-store installation is required. Production TLS uses `caFile`, `clientCertificateFile` (PKCS#12) and an env/secret reference for its password. Never disable hostname verification to fix a certificate mismatch.

Task 2.5 offline verification (no broker): `dotnet test src/FlowSharp.slnx -c Release --filter "FullyQualifiedName!~TransportIntegrationTests&FullyQualifiedName!~FlowIntegrationTests"`. This excludes real-wire tests explicitly, rather than treating them as passed. With MQTT ingress, block policy delays ACK until mailbox capacity is available; DropOldest records an eviction and ACKs the replacement. Neither policy guarantees durable downstream delivery. Failed/uncertain outgoing publishes are not automatically replayed.

From the repository root:

```powershell
dotnet restore src/FlowSharp.slnx --configfile ops/NuGet.Config
dotnet build src/FlowSharp.slnx -c Debug
dotnet test src/FlowSharp.slnx -c Debug --no-build --logger trx --results-directory D:/Dev/BuildArtifacts/FlowSharp/test-results/mqtt-close-debug
dotnet build src/FlowSharp.slnx -c Release
dotnet test src/FlowSharp.slnx -c Release --no-build --logger trx --results-directory D:/Dev/BuildArtifacts/FlowSharp/test-results/mqtt-close-release
```

The closure commands above run the complete suite without filters, including temporary MQTTnet brokers on real loopback TCP/TLS sockets and the real-interpreter soak. No broker installation is needed. Demo integration reads `<FLOWSHARP_CONFIG or D:\Configurations\FlowSharp>/projects/demo-plant/flow.yaml`; it overrides endpoints/test credentials and mocks the OPC UA sink only in memory, never rewriting the fixture. The user must separately validate their external broker; these tests do not prove other broker implementations or production network compatibility. Current Debug/Release results: 338 passed, 0 failed, 0 skipped each. Only D:\Dev\NuGetLocalFeed is configured in ops/NuGet.Config; no remote source is enabled. Build output goes to `D:\Dev\BuildArtifacts\FlowSharp\<project>`. Nothing is published or installed globally by these commands. Test fixtures/reports belong in BuildArtifacts, not the repository.

## HTTP and Folder

No additional global installs are required. The complete Debug/Release commands in Installation now include both connectors. Current final results: **421 passed, 0 failed, 1 skipped** each; the Windows HTTPS certificate test is explicitly skipped.

Host appsettings options (configure externally yourself; this implementation did not write them):

```json
{
  "Http": {
    "ListenAddress": "127.0.0.1", "Port": 1880,
    "MaxBodyBytes": 1048576, "TimeoutMs": 30000, "MaxConcurrency": 64,
    "ApiKey": "${secret:http-api-key.txt}"
  },
  "Folder": { "Roots": { "work": "D:\\TrustedFlowFiles" } }
}
```

Folder roots must already exist and must not contain reparse ancestors. Http:Port must differ from Editor:Port (default comparison 5000). Http API key/certificate passwords accept env/secret references only. Optional Http:CertificateFile is relative to config/pki: **file-based HTTPS import is currently unsupported on Windows**; it fails closed. Host-managed certificates are available through the programmatic API but unverified. Do not expose unencrypted API keys on an untrusted network.

Example HTTP flow:

```yaml
schema: 1
name: http-echo
nodes:
  - id: input
    type: http-in
    route: /echo
    method: POST
    maxBodyBytes: 1048576
    timeoutMs: 30000
    wires: [[reply]]
  - id: reply
    type: http-response
    statusCode: 200
```

Start with `dotnet run --project src/FlowSharp.Host -c Release -- run <config>/projects/http-echo/flow.yaml`, then POST JSON/text/binary to http://127.0.0.1:1880/echo. Preserve `msg.Properties["http.replyId"]` through transformations. Missing replies yield 504; unknown/duplicate reply ids are catchable errors. Excess concurrency yields 503; body limit 413; malformed JSON 400; unknown route 404; wrong method 405. Timeout does not undo downstream actions. Under dropOldest an evicted request times out instead of receiving a false success.

http-request settings: url/method/headers/encode/decode/contentType/timeoutMs/maxBodyBytes/followRedirects/maxRedirects and tls.clientCertificateFile/clientCertificatePassword. Credential headers must use references such as `Authorization: ${secret:authorization.txt}`; values must include any required Bearer prefix. Standard certificate validation cannot be disabled. Runtime outbound headers use http.requestHeaders; response status/headers use http.statusCode/http.headers.

Example Folder nodes (root alias comes from host configuration):

```yaml
schema: 1
name: folder-copy
nodes:
  - id: watch
    type: folder-watch
    root: work
    path: incoming
    glob: '*.json'
    stableMs: 500
    debounceMs: 200
    rescanMs: 1000
    wires: [[read]]
  - id: read
    type: folder-read
    root: work
    mode: json
    wires: [[write]]
  - id: write
    type: folder-write
    root: work
    path: latest.json
    overwrite: true
```

Read/write/move use configured path or msg.Properties["folder.path"]. Move uses destination or folder.destination and optional destinationRoot. Watch can configure recursive, pollMs and eventCapacity. Read/write maxBytes defaults to 16 MiB; write/move overwrite defaults false. Watch is volatile: duplicate/replayed hints and missed transient changes are possible; rescans recover surviving files, not history. Atomic write prevents partially replaced destination files but does not guarantee power-loss durability. Do not grant untrusted users directory-replacement or hard-link permissions under configured roots.

Both connector E2E demos run as integration tests: real HTTP request→runtime transform→response, and real watch→read→runtime transform→atomic write→move. Transformations in these demonstrations are C# test nodes, not QBSharp scripts. All filesystem test activity is beneath BuildArtifacts, not the repository or production configuration.

## OPC UA

The connector and in-process test server use OPC Foundation NuGet packages; no global server installation is needed. Run the complete verification with `dotnet build src/FlowSharp.slnx -c Debug` and `dotnet test src/FlowSharp.slnx -c Debug --no-build`, then repeat with `-c Release`. Tests use unique PKI directories beneath BuildArtifacts and do not modify the external demo or production PKI. Current closure: 363 passed, 0 failed, 0 skipped in each configuration.

Example (adapt host/node ids and provision trust before using a secured server):

```yaml
connections:
  plc:
    type: opcua
    endpoint: opc.tcp://localhost:4840
    securityPolicy: Basic256Sha256
    securityMode: SignAndEncrypt
    identity: user
    username: ${env:UA_USER}
    password: ${secret:ua-password.txt}
    timeoutMs: 5000
    keepAliveMs: 1000
nodes:
  - id: ua-value
    type: opcua-subscribe
    connection: plc
    nodeId: 'ns=2;s=Temperature'
    publishingIntervalMs: 1000
    samplingIntervalMs: 250
    queueSize: 10
    discardOldest: true
    wires: [[print]]
  - id: print
    type: debug
```

PKI defaults to `<config>/pki`, with own/trusted/issuers/rejected stores. Unknown server certificates fail connection; review and provision trusted certificates administratively, never auto-accept them to bypass validation. Certificate identity uses `identity: certificate`, a confined `certificateFile` PKCS#12 path and optional `certificatePassword: ${secret:...}`. Only None and Basic256Sha256 policies are implemented. Node types also include opcua-read/write/browse/call. Write uses nodeId, dataType (Double default), and optional valueProperty or valueFrom such as `payload.valueF`. Call uses objectId/methodId and an arguments list of `{dataType, value}`.

Read/subscribe output JSON value/quality/timestamps except ByteString, which outputs binary with quality/timestamps in opcua.* properties. Block/dropOldest use runtime mailbox policy. Server sampling, queue overflow and disconnections may lose intermediate updates; reconnect recreates monitored items but does not recover durable history. Write/call failure may have an unknown remote outcome and is not automatically replayed. Service cancellation remains limited by synchronous Foundation operation timeouts. External-server and production-PKI compatibility require separate user validation.

## Configuration

Default root: `D:\Configurations\FlowSharp`. Override with `FLOWSHARP_CONFIG`. Host optionally reads `<config>/appsettings.json` and uses `<config>/projects` as the confined flow root, `<config>/secrets` for secret references and `<config>/state` for optional persistence. An explicit flow argument must still lie inside that flow root. Do not put literal credentials in command-line arguments or tracked YAML.

## Headless commands

### Demo: no credentials and no network

```powershell
dotnet run --project src/FlowSharp.Host/FlowSharp.Host.csproj -c Release --no-build --no-restore -- demo D:\Configurations\FlowSharp\projects\demo-plant\flow.yaml
```

Only this command selects explicit placeholder environment/secret providers. They are local loader delegates, not process environment updates or saved configuration. The command reads the real demo's two YAML files/scripts, substitutes mock source/sink node types in memory, and exercises synthetic scale, invalid-input, binary and short-frame messages. MQTT/OPC UA connections are **not opened**. Success is exit 0 after the assertion summary; this is not a broker integration test. The demo fixture contains Set(...) in decode-raw and requires no script adaptation.

### Strict validation

```powershell
dotnet run --project src/FlowSharp.Host/FlowSharp.Host.csproj -c Release --no-build --no-restore -- validate D:\Configurations\FlowSharp\projects\demo-plant\flow.yaml
```

Validation loads includes/interpolation and compiles every script. It opens no broker connections. Undefined `${env:...}` is an error with YAML file/line/column and exit 1, **even immediately after running demo**. Supply required credentials through your normal process environment/secret files without printing them. In the current unconfigured environment, demo succeeds while validate deliberately fails on a missing environment variable in connections.yaml.

### Run common-node flows

```powershell
dotnet run --project src/FlowSharp.Host/FlowSharp.Host.csproj -c Release --no-build --no-restore -- run D:\Configurations\FlowSharp\projects\my-flow\flow.yaml
```

Run starts the runtime and waits until Ctrl+C. Core built-ins are inject/debug/script/catch/status/comment. Pre-existing Host wiring now supplies the MQTT factory, so **run can connect to MQTT**; do not invoke it as a task 2.1 configuration-only test. That transport behavior has not been accepted/tested in task 2.1. OPC UA remains deferred. `--persist` opts into Context persistence under state; omit it for volatile stores. Programmatic InjectAsync and configured once/intervalMs sources are supported. For an embedding application, register a node factory explicitly for additional nodes; mocks are not production connectors.

## Script data

Use Has/Get/Set for object keys:

```vb
If Not Has(msg.Payload, "value") Then
    Send(2, msg)
    Return
End If
Set(msg.Payload, "valueF", Get(msg.Payload, "value", 0) * Param.Get("scaleFactor", 1) + Param.Get("offset", 0))
Send(1, msg)
```

Binary conversion:

```vb
Dim counter = Bytes.ReadInt32(msg.Payload, 0, "BE")
Dim reading = Bytes.ReadSingle(msg.Payload, 4, "BE")
msg.Payload = New Dictionary(Of String, Object)()
Set(msg.Payload, "counter", counter)
Set(msg.Payload, "reading", reading)
Send(1, msg)
```

Do not use indexed assignment or set_Item. JSON key matching is case-sensitive. Missing direct reads fail; Get defaults only for an absent key, not a present null. Ports in scripts are 1-based. Scripts must Send explicitly; mutations alone do not forward a message. Multiline code must use a YAML literal block (`|`). See ARCHITECTURE.md for exact JSON/binary/text conversion, root-string semantics, clone rules and Context limitations.

```vb
Context.Node.Set("count", Context.Node.Get("count", 0) + 1)
```

Context writes are awaited host calls. Flow/Global stores can be shared by workers; Get+Set across workers is not an atomic increment. Scripts are trusted code, not hostile-code sandboxed.

## Includes and editing

```yaml
schema: 1
include:
  - connections.yaml
  - {file: fragments/worker.yaml, as: worker, params: {scaleFactor: 2}}
params: {offset: 32}
nodes:
  - {id: entry, type: inject, wires: [[worker/process]]}
```

Includes are graph expansion only; no implicit entry/exit behavior. Namespaces prefix node/connection names and local wires. Including/ancestor parameters override include arguments and child defaults. Depth is at most eight; escapes, reparse points, cycles and node/connection collisions fail.

**YAML comments do not survive when the graph is rewritten by FlowWriter. Formatting may also change. Every successful writer replacement creates a unique backup of the previous file, even if no graph value changed.** Validation or conflict failures do not constitute a successful write. The backup preserves original bytes including comments. Never serialize resolved credentials back to YAML.

Library usage, with operational backups configured explicitly:

```csharp
var writer = new FlowWriter(Path.Combine(configRoot, "projects"), Path.Combine(configRoot, "backups"));
var snapshot = await writer.ReadAsync(flowPath, ct);
// Validate any edited raw YAML and compile its scripts before deploying.
var saved = await writer.SaveAsync(snapshot, editedRawYaml, ct);
```

The library fallback backup location is `<flowsRoot>/backups`. Included files are edited/saved separately. There is no web editor or deploy command yet. Persistent Context atomic writes are a separate API and do not create flow backups. A stale snapshot fails with CONFLICT rather than overwriting somebody else's changes.

## Soak and evidence

The real-interpreter test contains an ordinary 100k case and an extended 1M case (Category=ExtendedSoak). To execute the million-message case alone in Release:

```powershell
dotnet test src/FlowSharp.Tests/FlowSharp.Tests.csproj -c Release --no-build --no-restore --filter "FullyQualifiedName~RealQBSharpMillionMessagesFiveNodesIntervalMemory" --logger "console;verbosity=normal" --logger trx --results-directory D:\Dev\BuildArtifacts\FlowSharp\test-results\million-soak
```

It uses five bounded nodes (inject -> script -> script -> script -> counting sink), the actual QBSharp interpreter, synthetic JSON and no brokers/persistent Context. It samples managed memory and process working set every 100k messages after drain; forced-GC endpoints are labeled separately. Reports use unique names under `D:\Dev\BuildArtifacts\FlowSharp\reports`. Interval managed readings are GC-sensitive, process working set includes JIT/native/runtime/test-runner memory, and the isolated run is preferable to a parallel full-suite run for interpretation. No stable-memory claim should be inferred without inspecting a plateau.

## MQTT task 2.1 — configuration-only verification

MQTTnet 4.3.7.1207 is already referenced by FlowSharp.Connectors.Mqtt; no broker or global installation is required for the configuration tests:

```powershell
dotnet test src/FlowSharp.Mqtt.Tests/FlowSharp.Mqtt.Tests.csproj -c Release --no-build --no-restore --filter "FullyQualifiedName~ConfigurationTests" --logger "console;verbosity=minimal"
```

This selects 33 tests (10 existing + 23 added in task 2.1). It excludes transport/node/integration tests, not just real external-broker tests. Task 2.1 inspects pki paths using generated dummy files; it does not prove certificate validity or TLS handshakes.

MqttConfiguration.Parse consumes a resolved ConnectionDefinition without creating a transport. Its defaults are: host required, port 1883/8883 according to TLS, protocol 3.1.1, generated clientId, cleanSession true, expiry 0, keepAlive 15 seconds, timeoutMs 5000, no TLS/LWT. MQTT5 expiry is uint32; keepalive is 1..65535; invalid combinations and unknown fields produce sanitized MQTT_CONFIG errors. Password requires username; certificate password requires TLS and a certificate. Explicitly set a stable clientId for session continuity. Loader passwords must reference env/secret values; do not put literal credentials in YAML.

An example with **no nodes** is provided at `ops/mqtt-task21.example.yaml`; it is not copied to external configuration or executed automatically. Binary LWT payload configuration uses base64; text uses UTF-8; JSON uses serialized YAML data. Schemas for connection/TLS/LWT and mqtt-in/mqtt-out are public through MqttSchemas. New schema metadata does not certify node/wire functionality.

## MQTT task 2.3 — output verification without a broker

```powershell
dotnet test src/FlowSharp.Mqtt.Tests/FlowSharp.Mqtt.Tests.csproj -c Release --no-build --no-restore --filter "FullyQualifiedName~MqttOutputTests" --logger "console;verbosity=minimal"
```

There are 37 output tests using an in-memory fake, not MQTTnet's real client. At task 2.3 closure the selected suite had 211 tests. The current installation filter also includes task 2.4 input/matcher cases (270 selected tests), but still excludes wire/integration and combined backpressure/reconnect classes. Do not run `Host run` or unfiltered real-wire tests for these offline tasks.

An output definition (documentation example only):

```yaml
- id: publish
  type: mqtt-out
  connection: broker
  topic: plant/out/temperature
  encode: json
  qos: 1
  retain: false
```

A configured topic wins over message.Topic; omit it to use message.Topic. Default encode is binary; set json/text explicitly and supply the corresponding runtime payload kind. Empty binary is valid. Wildcard publish topics and kind mismatches fail before reaching the transport. Output nodes must have completed StartAsync; processing is awaited and cancellable. There is no automatic replay of a failed message.

Optional MQTT5 metadata is `Properties["mqtt.userProperties"] = [{"name":"trace","value":"one"},{"name":"trace","value":"two"}]`. Order and duplicate names are retained. Omit the key or use an empty array for none; explicit null/malformed data fails. Values must be MQTT UTF-8 strings (no NUL, max 65,535 bytes per name/value). This metadata-contract verification is not a real wire/MQTT5 guarantee.

## MQTT task 2.4 — input/source verification without a broker

```powershell
dotnet test src/FlowSharp.Mqtt.Tests/FlowSharp.Mqtt.Tests.csproj -c Release --no-build --no-restore --filter "FullyQualifiedName~MqttInputTests|FullyQualifiedName~MqttTopicMatcherTests" --logger "console;verbosity=minimal"
```

The focused run selects 39 input/source cases and 20 topic matcher cases, all in-memory. The safe installation filter now selects 270 tests with regressions; it still excludes real-wire/integration and combined backpressure/reconnect test classes. Do not treat excluded tests as passed or skipped, and do not run Host run for this no-network task.

An input definition (documentation example only):

```yaml
- id: temperatures
  type: mqtt-in
  connection: broker
  topic: plant/+/temperature
  qos: 1
  decode: json
  wires: [[scale]]
```

Omit decode for raw binary (including empty buffers). Choose text for strict UTF-8 String or json for JSON objects/arrays/scalars/null. JSON is not guessed from content and code is not text-interpolated. Invalid UTF-8/JSON fails as MQTT_DECODE at the node's YAML source and may go to catch; the next message can continue. Metadata is in Topic and Properties mqtt.topic/qos/retain/duplicate/userProperties.

Ordinary filters support `+` (one level, including empty), final `#` (zero or more levels), exact case-sensitive names and explicit `$SYS/...` filters. Root wildcards do not select system topics. Shared subscription filters are not supported. Matching uses a host helper after reproducing MQTTnet's empty-level mismatch; this does not validate broker matching behavior.

Identical filters share the maximum requested QoS subscription; no redundant SUBSCRIBE is issued when it is unchanged. Disposal removes the local receiver, updates the remaining maximum or unsubscribes the last owner. Stale packets after local removal are ignored/ACKed. This is fake-tested lifecycle behavior, not a remote subscription guarantee after failures.

**MQTT ACK is after raw source-mailbox acceptance, not after downstream completion.** Decode errors can occur after ACK. Acceptance cancellation/failure does not ACK, but earlier matching recipients may already have accepted. Delivery is volatile; no downstream checkpoint, automatic durable replay or deduplication is implied. See OPENPOINTS for tested startup/retained behavior and task 2.5 concurrency/recovery limitations.

Failures are reported honestly; generated evidence is retained. No commit, push, publish, package packing or global installation is part of these tasks.
