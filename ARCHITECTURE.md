# Architecture — Gate 1 and connectors MQTT, OPC UA, HTTP, Folder

## Simulated scheduler prototype (2026-11-14)

Step A is implemented (Debug/Release 613 passed, one HTTPS skip; browser e2e 16/16): simulated event mailboxes are consumed by a serialized DrainAsync round driver instead of per-slot background workers. Each round freezes all available deliveries before running nodes; deterministic sorting is target/sender/sequence. Real workers are unchanged. Step latching and time-trigger routing remain separate; unified real scheduling and runtime snapshots are not implemented. Simulated Block channels are unbounded; DropOldest and real channels remain bounded. Each queued Delivery owns its ordering metadata. Event rounds use a per-DrainAsync counter independent of time-trigger bookkeeping.

## Numeric step scripts

The optional `FlowSharp.Scripting.CodeSharp` library references Core, CodeSharp and the PySharp/MatSharp/QBSharp adapter packages. It does not reference Runtime, connectors or JupyterSharp. `ScriptStepNodeFactory.Create` is passed to Runtime's existing node-factory hook; other node types fall through unchanged. Runtime itself still has no interpreter dependency, and freeze/compute/update/send remains in FlowRuntime.

FlowLoader recognizes script-step, flattens state into Settings (state is a setting, not an ignored Structural key), requires periodMs/code/state and validates the shared Core/ScriptStepVariables binding subset. Output declarations are the node's output port names, state declarations are its state-map keys. The factory constructs one owned ILanguageSession per component and converts MATLAB MValue scalars and CLR numbers; non-finite/non-numeric outputs are refused transactionally. Named inputs and declared state are rebound from frozen values on every activation. No host callback is needed.

YAML-loaded native-equivalent loops, state isolation, time participation and real-clock progress are exercised through production wiring. The workspace cannot be cleared through CodeSharp; persistent model state outside declared JSON remains unsupported, not sandboxed. Cancellation flags determine timeout behaviour; maxSteps is not enforceable by the current contract. The CLI/Host is deliberately unchanged.

## Graph model: nodes, edges, ports (schema 2)

The language semantics are in LANGUAGE.md; this section is the implementation map. `FlowSharp.Core` defines `NodeDefinition` (with `OutputPorts`/`InputPorts`, defaults `out`/`out1..N` and `in`), `EdgeDefinition` (id, `PortReference` from/to, type, settings, source location) and `FlowDefinition.Edges`. `FlowGraph.Resolve` is the only conversion point: it validates ports and identities and turns schema 1 `Wires` into `forward` edges (`FlowGraph.WireEdgeId`). `FlowLoader` reads schema 1 and 2 (edges namespaced in includes; root schema enforced on included files). `FlowRuntime` builds its routing table, cycle detection and fan-out from the resolved edges only, and stamps `FlowMessage.Port`; non-`forward` edge types fail at start with `EDGE_TYPE`. `FlowMigration` + Host `migrate` rewrite raw YAML from schema 1 to 2 through `FlowWriter`. Edges are routed synchronously at send time; stateful edge plugins (delay, buffer) will need their own worker, which is not built yet.

## Time: session clock and step components

`FlowClock` (Runtime) is real (`TimeProvider`, system by default) or simulated (fixed start). `FlowRuntime` keeps a priority queue of activations (instant, insertion sequence, node id). Nodes whose instance implements `IStepComponent` (Core/Time.cs) get a `StepState`: JSON state, pending and committed input latches, last activation, count. `EnqueueAsync` stamps `LogicalTime`/`ReceivedAt` on every message and latches messages addressed to step components instead of queueing them. `ProcessInstantAsync` dequeues the components due at an instant and runs freeze, compute, update, send (LANGUAGE.md §4). Simulated: `AdvanceAsync` processes instants in order with `DrainAsync` after each one. Real: `RealTimeLoopAsync` waits with the provider until the next scheduled instant. Built-in `pid` and `first-order` are in `StepNodes.cs`. `InjectNode` sends its `once` message inside `StartAsync`.

## Web application: editor and dashboard

`FlowSharp.Editor` (library): `FlowDocument` edits the schema 2 YAML tree directly (add/move/rename/delete nodes and edges, ports, settings, time), `FlowView` is the read model, `CanvasGeometry` the node/port/edge layout. The same layout exists in JavaScript (`wwwroot/js/geometry.js`); a test compares the two on the same inputs.
`FlowSharp.Web`: Blazor Server. Blazor draws nodes (HTML), edges (SVG) and keeps all state; `canvas.js` only handles gestures (pan, zoom, drag, connect) and reports them through `[JSInvokable]` methods. Validation is the real `FlowLoader` run on the unsaved text (`LoadAsync` with text overrides, placeholder env/secrets), so the editor shows the errors the runtime would give.
Sessions belong to `SessionService`, not to browser circuits: one session per project, a restart replaces it, a closed tab does not stop it. In Embedded mode `EmbeddedHostedService` starts the fixed project and the editor routes are not mapped. Development mode refuses non-loopback binding (`RemoteBindingGuard`).

## HTTP connector

One HttpNodeFactory per runtime owns embedded Kestrel, request concurrency admission and an ephemeral correlation registry; no HTTP connection definition is required. Default ingress is 127.0.0.1:1880, separate from the future editor listener. Host rejects equal Http:Port and Editor:Port. Routes are literal YAML paths (templates intentionally unsupported); method mismatch returns 405 with Allow, unknown route 404. Content-Type selects JSON/text/binary, with strict JSON/UTF-8 parsing; empty input is binary. Fixed/chunked bodies are streamed within maxBodyBytes, excess yields 413, invalid content 400.

Each accepted request owns a random `http.replyId` in msg.Properties. A response atomically removes its correlation: unknown/expired/duplicate ids become managed node errors; only one response can win. Default deadline is 30 seconds over reading, mailbox admission and response wait; unanswered work returns 504 and releases state. Global/per-input concurrency limits reject excess with 503. Block waits for runtime mailbox capacity; dropOldest may evict an earlier request whose caller then times out. Timeout/disconnect does not roll back downstream side effects. No durable/exactly-once request execution is claimed. Shutdown cancels pending requests.

HttpClient output supports headers, JSON/text/binary encoding, decode selection, streaming response limits, timeout and bounded redirects. TLS server validation remains platform-default strict; bypassing validation is not supported. Credential-like YAML header names (authorization/cookie/token/key/secret/password) and certificate passwords must use env/secret references, optionally via parameters. Arbitrarily named secret-bearing headers remain the operator's responsibility. Runtime headers can also be supplied through http.requestHeaders; never log these messages indiscriminately. Connector diagnostics/logging suppress headers, body and raw details. API-key authentication is optional at host level.

HTTPS limitation on Windows: file imports deliberately fail rather than persist private keys outside configured artifacts. A programmatically host-managed certificate can be supplied, but its handshake is not verified here. The HTTPS self-signed test is skipped on Windows; client-certificate and HTTPS trust behavior are not acceptance evidence. This is an explicit incomplete platform feature, not an insecure fallback.

## Folder connector

FolderNodeFactory uses host-provided aliases for existing absolute roots; YAML and messages cannot introduce roots. Watch emits created/changed/renamed hints into a bounded event queue; debounce, size/readability stability checks and periodic rescan recover persistent files after lost hints/watcher errors. Runtime source admission uses existing mailbox policy. Rescans replay existing matching files after restart; transient files or same-size/same-timestamp changes can be missed. Stability is a heuristic, not a writer commit marker. Per-file tracking grows with observed directory contents.

Read enforces a size ceiling (16 MiB default, configurable to 256 MiB), strict JSON/UTF-8 or binary. Write stages in a sibling temporary file then moves/replaces; move supports trusted destination aliases. Output carries folder.path/name/root; watch adds event/size and rename oldPath. Paths from message properties are untrusted: rooted paths, dot traversal, device/invalid names and all reparse ancestors are rejected. No symlink/junction following occurs in scans. Repeated path validation is not protection against privileged concurrent directory replacement or hard-link attacks: root ACLs must restrict attackers. Atomic replacement is not a power-loss durability promise.

The host composes HTTP and Folder factories with the existing connectors. Filesystem tests use only unique BuildArtifacts roots; production config and demo YAML remain untouched.

## OPC UA connector

`src/FlowSharp.Connectors.OpcUa/FlowSharp.Connectors.OpcUa` contains the OPC Foundation client adapter, typed codec, validated configuration, shared session and five-node factory. The host composes MQTT and OPC UA factories over the runtime connection manager. A lease owns a shared session; the last reference tears it down. Keep-alive failure requests manager recovery using bounded exponential/jitter batches; registered monitored items are recreated on a new session. Status is propagated as NodeStatus. Calls and writes are issued once, never automatically replayed; a timeout does not establish that the remote operation had no effect.

Supported policies are explicitly None and Basic256Sha256, with None/Sign/SignAndEncrypt mode validation; other policies are rejected rather than downgraded. Default is Basic256Sha256/SignAndEncrypt with anonymous identity. User and certificate identity require security in YAML configuration. Password fields require env/secret references in FlowLoader. Diagnostics omit raw exceptions and credentials. Application certificates/trust are confined beneath the supplied PKI root (own, trusted, issuers, rejected); untrusted server certificates are rejected and recorded, not auto-trusted. Runtime may create an application certificate there; tests supply only unique BuildArtifacts PKI roots.

Read/subscribe map DataValue to JSON `{value, quality, sourceTs, serverTs}`, with Good/Uncertain/Bad quality; non-Good values are data, not exceptions. ByteString becomes an owned BinaryPayload instead, with quality/timestamps in Properties. All value messages include `opcua.nodeId`, numeric `opcua.statusCode`, `opcua.quality`, `opcua.sourceTs`, `opcua.serverTs`. Scalars/arrays/date strings use the codec; JSON-contained bytes (e.g. call results) use base64. Write supports explicit dataType and valueProperty/valueFrom; browse follows continuation points; call accepts configured typed arguments and reports result status/output arguments.

Subscriptions configure publishingIntervalMs (intervalMs fallback), samplingIntervalMs, queueSize and discardOldest. Defaults: 1000 ms publishing, sampling equal to publishing, queue 1, discard oldest. Foundation/server may revise these requested settings. Sampling is not event capture; intermediate changes can be missed. Server item queue overflow and disconnected-session notifications can be lost. New sessions restore registrations, not durable history. Runtime block waits for bounded mailbox admission; dropOldest evicts according to runtime policy. There is no durable inbox or end-to-end acknowledgement/checkpoint guarantee.

Implementation deviation: the selected Foundation adapter wraps synchronous service APIs in Task.Run and synchronously waits for mailbox admission in its notification callback. Cancellation cannot interrupt an already executing synchronous service; operation timeout bounds it. This is not fully async I/O and may occupy SDK/thread-pool workers under saturation. No production-scale starvation guarantee is claimed.

## MQTT integration boundary — closure

Complete Debug/Release suites exercise real TCP loopback sockets with MQTTnet brokers hosted in the test process. They cover v3.1.1/v5 subscription, all QoS levels, retained wildcard delivery, v5 ordered/duplicate user properties, empty/1 MiB buffers, manual QoS 1/2 receipt acknowledgement, and broker stop/restart restoring shared-node subscriptions. A suppressed PUBACK keeps a QoS 1 publication in flight during broker shutdown: its call fails and the connection manager reconnects without replaying that publication.

The actual demo YAML is loaded read-only. Tests override broker endpoint/credentials only in memory, mock the pre-existing OPC UA sink, and add an in-memory MQTT output for the binary branch. The real interpreter produces 77 F from 25 C, routes missing value to log-bad, decodes counter 42/reading 12.5, and routes non-JSON ingress to catch.

Default QoS 0 and volatile mailboxes give at-most-once delivery, not durable processing. QoS 1/2 wire handshakes do not establish exactly-once downstream execution: ACK follows mailbox acceptance, not downstream completion; decode errors can happen after ACK. Block delays acceptance/ACK, while dropOldest explicitly counts an eviction and ACKs the replacement. Failed partial fan-out can duplicate already accepted recipients on redelivery. There is no durable inbox or outbound replay queue. These tests establish loopback wire behavior with MQTTnet, not compatibility with external brokers or production networks.

## MQTT security and protocols (task 2.6)

The transport maps 3.1.1 to MQTTnet V311 and 5/5.0 to V500. Session expiry and user properties are v5-only; clean session and keepalive apply to both. TLS retains hostname checks; a custom CA replaces trust roots rather than disabling validation. Client authentication loads a password-protected PKCS#12 certificate, with certificates owned/disposed by the transport. Transport exceptions omit raw details and inner exceptions that might contain credentials.

In-process wire tests verified TLS 1.2/mutual authentication, rejection paths, CONNECT options and LWT after abrupt socket loss. They do not establish compatibility with external brokers or production PKI. YAML credentials must still originate from env/secret references; direct test-only settings do not relax loader policy.

## MQTT recovery and receipt boundary (task 2.5)

The shared session coalesces disconnect notifications and restores each active filter at its maximum local QoS before marking readiness. Delivery cancellation is reset before waiting for the manager gate, releasing blocked mailbox callbacks. Receipt failure can force reconnect even if the transport still claims connected. Retry batches use exponential capped backoff with jitter; exhausted batches pause before another attempt. Publications wait for readiness within their deadline and are never replayed automatically after failure.

Receipt ACK follows mailbox acceptance, not downstream completion. Block waits for capacity; DropOldest counts the evicted message and accepts/ACKs the replacement. Local multi-subscription delivery is not atomic: partial acceptance followed by failure can produce duplicates on redelivery. QoS 1/2 do not make volatile mailboxes or downstream processing durable/exactly-once. Real wire behavior remains for broker integration.

## Layout and dependencies

All solution/project/source files are under `src/`; operational NuGet configuration is under `ops/`; documentation is at the repository root. `Directory.Build.props` redirects bin/obj to `D:\Dev\BuildArtifacts\FlowSharp\<project>`, enables nullable/analyzers/warnings-as-errors, and supplies MIT package metadata. All FlowSharp projects target net11.0 only. QBSharp.Core 0.7.0-net11-preview.1 comes from the local feed.

- **Core:** immutable message envelopes, payload records, flow/node/connection definitions, source locations, context/node/script contracts. Logging contracts use the shared ASP.NET Core framework; there is no Core web application.
- **Flows:** YamlDotNet representation-model loader, include resolver, interpolation, sanitized diagnostics, safe display and unexpanded YAML writer.
- **Runtime:** bounded per-node mailboxes, built-in nodes, scoped context stores and independently usable shared connection manager.
- **Scripting.QBSharp:** ScriptEngine adapter, FlowSharp JSON bridge and binary helpers. No QBSharp.StandardLibrary dependency.
- **Host:** DI/configuration/logging and `validate`, `run`, `demo` commands. No web editor. Pre-existing MQTT transport code is present; its task-level verification is separate from the Gate 1 evidence.
- **Tests:** loader/writer, runtime, context, connection fakes, real scripting and measured soaks. The earlier spike and its regression tests remain separate.

## `msg.Payload`: complete boundary semantics

The runtime stores `JsonPayload(JsonNode?)`, `BinaryPayload(ReadOnlyMemory<byte>, ContentType?)` or `TextPayload(string)`. A script receives a new mutable `ScriptMessage` view per invocation. The envelope Id, hop count and error metadata originate from the runtime. Payload, Properties and Topic are writable; Id/Kind/Error are read-only script members. Message member names are case-insensitive; **JSON keys are ordinal and case-sensitive**.

### JSON

- JSON objects become FlowSharp `DynamicRecord`, implementing QBSharp Core member/property interfaces. Nested arrays become mutable CLR `List<object?>`; nested objects recursively become DynamicRecord. JSON null becomes Nothing, boolean becomes Boolean, string becomes String. Integral numbers use Int64 when representable; other numbers use Double. This is not an arbitrary-precision JSON number implementation.
- Direct member reads such as `msg.Payload.value` require the key to exist; missing reads raise a script error. Direct member assignment sets a key. `Keys` exposes a list of keys unless an actual JSON key of that name shadows it.
- Prefer **`Has(obj, key)`**, **`Get(obj, key, default)`**, **`Set(obj, key, value)`**. These support DynamicRecord, string/object dictionaries and JsonObject. Has distinguishes absent from present-null; Get returns the default only when absent, not for explicit null. Has(Nothing, key) is false and Get(Nothing, key, default) returns the default. Set requires a mutable object and does not perform dotted-path expansion or array indexing.
- Do not use `msg.Payload("k") = value` or `set_Item` in flow scripts. The supported generic update syntax is `Set(msg.Payload, "k", value)`.
- On Send, bridge object/list/scalar data is rebuilt as branch-owned JsonNode. Non-JSON objects and cyclic/excessively nested bridge data are rejected rather than exposing arbitrary CLR instances; bridge serialization caps nesting at 64.
- `Json.Deserialize(text)` creates bridge data; `Json.Serialize(value)` emits JSON text. Assigning that text is not equivalent to assigning the parsed object.

### Binary

- Binary input becomes a **private byte[] copy** for the script. Input buffers cannot be mutated through this script view. Bytes.Write* returns a new array and never changes its input; assign the returned array to Payload to use it.
- A byte[] assigned to Payload becomes BinaryPayload on Send, copied again at the script boundary. An incoming binary ContentType is retained. A new binary payload originating from non-binary input has no ContentType.
- The scheduler shares read-only binary memory between branches instead of copying it; runtime/custom-node authors must honor the no-in-place-mutation contract. Script boundary copying is deliberately more conservative.
- Bytes supports Length/Slice/Concat, hex/base64/UTF-8, signed Int16/32/64 and Single/Double BE/LE reads/writes, Modbus CRC16, IEEE CRC32 and gzip. Gunzip caps output at 16 MiB. Reads/writes validate bounds; invalid endian labels fail. Helpers are synchronous and intended for trusted bounded inputs, not forcibly interruptible native work.

### Text and payload type changes

- Text input is String; assigning String to a message originally carrying text or binary produces TextPayload.
- **A message originally carrying JSON retains JSON semantics for a root String**, including subsequent String assignments. NewMsg starts with an empty JSON object, so assigning a String to it produces a JSON-string payload, not TextPayload.
- Assigning a dictionary/list/null/boolean/number produces JsonPayload regardless of the incoming kind. Assigning byte[] produces BinaryPayload. Thus the demo decoder changes binary to JSON by assigning a dictionary and populating it with Set.
- `msg.Kind` mirrors those rules: binary for byte[], text for String whose original message was not JSON, otherwise json. There is no explicit script API to force a TextPayload from an originally JSON message yet.

### Send, clone and errors

Send ports in scripts are **1-based**; Core/runtime ports are 0-based. Send zero or many times, and explicitly await the host send inside the interpreter. Each Send converts/snapshots the mutable view; later mutation cannot change already delivered branches. Mutations with no Send are not automatically forwarded. Clone preserves Id and creates independent JSON/properties/binary script data. NewMsg generates a new Id and empty Properties/JSON payload. Properties must remain an object on conversion.

A script is wrapped in `Sub Run(msg)` and initialized once. A node-local parser cache parses the declaration and call expression once; QBSharp still guards the invocation AST. Every `Run(msg)` evaluation resets steps and receives a fresh timeout/cancellation token. There is one session and one sequential mailbox worker per script node. Globals persist within that session; Run-local declarations are recreated. Durable application state belongs in Context. Failures do not roll back prior sends or mutations to host context. Parse/runtime diagnostics are mapped back to CodeSource in YAML, with generic error text to avoid leaking script data. Literal `code: |` blocks are required for multiline scripts; folded/multiline quoted scripts are rejected for accurate mapping.

## Includes and sub-flows

The configured flow root used by Host is `<config>/projects`. Paths are relative to the including file, remain under that root, and reject reparse points. Parent navigation is allowed only while it stays inside the root. Include depth is at most **eight edges** beyond the root; active-path cycles fail. Reusing one fragment in different branches is allowed.

An include is either `file.yaml` or `{file: file.yaml, as: ns, params: {...}}`. Root documents require schema 1; fragments may omit schema. Includes recursively merge **params, connections and nodes only**. Node/connection collisions fail even if definitions match.

`as` prefixes included node ids and connection names, and rewrites local wires and connection references. Nested prefixes compose (`outer/inner/node`). The parent may wire into `ns/node`; included nodes may wire out to visible parent ids. Parameter keys are not namespaced. Other setting strings, including catch/status scope lists, are not graph-reference-rewritten: use the effective qualified ids there.

Parameter precedence for included nodes is: node-level defaults < fragment defaults < include arguments < including document parameters < ancestor overrides. Each sibling gets its own scope. Root Flow.Parameters aggregates included defaults in include order (later defaults win), then root parameters override; per-node scopes retain distinct include argument values. Tests cover both behaviors. Param.Get reads the effective per-node parameters, not an interpolated script source.

**Sub-flow decision:** a reusable sub-flow is only an expanded node group in the same graph. There are no include-entry/include-exit markers, wrapper node, private scheduler, call stack or automatic entry/exit wiring. Entry and exit nodes are ordinary explicitly wired node ids. Each namespaced instance has its own node/mailbox/context identity. This intentionally simple v1 semantics is also recorded in OPENPOINTS.md.

## Interpolation, redaction and writer

Non-code data recursively resolves `${params.name}` (including dotted lookup), `${env:NAME}` and `${secret:file}`. Whole-value parameter references retain JSON type; mixed text renders scalar substitutions. Undefined references and cycles fail with file/line/column. Environment/secret results are literal external values, not recursively interpreted script text. Secret paths are separately confined; no code text substitution ever occurs.

Normal FlowLoader uses the real process environment and secret files. Host **only selects placeholder providers for `demo`**; `validate` and `run` have no fallback, no environment mutation and no saved mock credentials. Injected provider delegates are available for explicit library tests. Resolved definitions contain sensitive values and must not be logged/serialized to an editor indiscriminately; FlowDisplay suppresses resolved data. Script Log preserves severity but suppresses arbitrary content. Status(text) similarly suppresses script text. Debug observer events carry payload clones to trusted consumers; the logger records only counts/hops.

FlowWriter accepts an **unexpanded RawFlowDocument/raw YAML**, not resolved FlowDefinition. It preserves code/reference scalar content, not YAML comments/formatting. Reading normalizes the displayed YAML. Every successful SaveAsync replacement, including a no-op graph rewrite, creates a unique exact-byte backup of the prior file. SHA256 conflict checks and a cooperative file lock reject stale edits; a temporary file is flushed and File.Replace commits atomically. Configure backupsRoot as `<config>/backups`; the library fallback is `<flowsRoot>/backups`. An included fragment is saved separately using its own snapshot. Writer validates YAML structure, not full deploy schema/scripts; the future deploy service must validate before SaveAsync. Failed staging files and lock files are retained; failed validation/conflict does not count as a successful write.

## Scheduler and context

Mailbox capacity defaults to 256, policy block; dropOldest is explicit. Each node processes one message at a time. InjectAsync clones input before awaiting acceptance; Send snapshots all branches before awaiting any target, then enqueues targets in wire order. A slow first branch delays later delivery; fan-out is not a distributed atomic transaction. DrainAsync tracks accepted/blocked/dropped/downstream work, but is a quiescence barrier, not a barrier against future source emissions. Stop producers before requiring a permanent drain.

MaxHops defaults to 128. Saturated cyclic internal Block edges fail fast with CYCLIC_BACKPRESSURE instead of deadlocking; external injection and acyclic edges still block. Error delivery to catch also fails fast on congestion. Catch supports scope/all, resets the error path hops, carries sanitized MessageError and prevents recursive catching of already-marked error messages. Catch congestion emits CATCH_DELIVERY_FAILED; delivery is not durable/reliable. There is no crash recovery or at-least-once guarantee.

Built-ins: inject (API, optional once/intervalMs), debug, script, catch, status and comment. Status event input has its own bounded lossy mailbox. Pump tasks are tracked and disposed. Custom nodes must await sends and honor cancellation. Debug observers must return promptly; their exceptions are isolated. Connector definitions can be loaded but runtime execution refuses unsupported types unless a test factory explicitly mocks them.

Context.Node/Flow/Global stores clone reads/writes. Persistence is opt-in under `<config>/state` via Host `--persist`; node/flow paths use hashed names. Initialization reads JSON, and SetAsync serializes commits, writes/flushed temp files and atomically renames before committing memory. Explicit null is distinct from a missing key/default. State writes are atomic replacements, **not flow-writer backup operations**. One active owner per persisted file is required; no multi-process locking, encryption, eviction or transactional multi-key commit. Get+Set is not an atomic read-modify-write across different workers.

ConnectionManager shares named factories through ref-counted leases and awaits connect/disconnect/disposal. ReconnectAsync applies bounded exponential backoff+jitter and status events. Gate 1 tested it with doubles only; connectors must signal actual disconnects.

## MQTT task 2.1 — contracts/configuration only

The existing `FlowSharp.Connectors.Mqtt` project references Core, Runtime and MQTTnet 4.3.7.1207. IMqttTransport defines awaited connect/disconnect/subscribe/unsubscribe/publish operations and received/disconnect notifications; MqttPublication carries binary data/QoS/retain and optional user properties. MqttDelivery carries an acknowledgement callback. These are transport boundaries, not proof of implemented wire semantics.

MqttSchemas describes immutable connection, TLS, LWT and mqtt-in/mqtt-out configuration metadata. MqttConfiguration.Parse accepts a resolved ConnectionDefinition, returns typed MqttSettings, and creates no client/socket. Unknown options and invalid combinations fail with a sanitized MQTT_CONFIG diagnostic at the YAML connection SourceLocation. The loader separately enforces password reference provenance; direct trusted construction of MqttSettings bypasses the parser.

Defaults after parsing: protocol 3.1.1, port 1883 (8883 if TLS), clean session true, expiry 0, keepalive 15 seconds, timeout 5000 ms, generated client id, no TLS or LWT. MQTT5 expiry accepts the full uint32 range; nonzero expiry with 3.1.1 is rejected. Keepalive accepts 1..65535 (disabled/zero is not supported). Password requires username; client-certificate password requires TLS and a configured certificate. Pki files must exist and be confined non-reparse files. Their certificate content/chain/hostname validation is deferred, not tested by parsing. Binary LWT configuration is base64; JSON LWT is serialized JSON; text uses UTF-8.

The existing MqttNodeFactory constructor parses named settings and accepts a shared ConnectionManager. The task 2.1 test verifies preparation does not call the supplied transport factory. Acquisitions, actual connection lifetimes and retry behavior are task 2.2 evidence, not task 2.1 evidence. Later resumption verified 23 lifecycle tests before completing task 2.3; no real transport was started. See ROADMAP/OPENPOINTS for the staged acceptance boundary.

## MQTT output — task 2.3

Output nodes acquire their shared lease on StartAsync and require startup to complete before processing an outgoing message. They reject post-disposal calls. Node-settings topic takes precedence over message.Topic; absent configuration falls back to message.Topic. A topic is mandatory and cannot contain publish wildcards, NUL or invalid UTF-8. QoS is validated as 0/1/2, retain defaults false and encode defaults binary. BinaryPayload passes raw memory; TextPayload uses strict UTF-8 with encode=text; JsonPayload uses serialized JSON with encode=json (including JSON null -> UTF-8 `null`). Kind mismatches raise a sanitized MQTT_ENCODE diagnostic at the output YAML source.

`Properties["mqtt.userProperties"]` is an optional ordered array of objects `{name: string, value: string}`. An absent key or empty array is valid. Present null, non-array data or malformed entries are errors, not silent omissions. Duplicate property names and order are preserved. Names/values are valid MQTT UTF-8 strings, no NUL, at most 65,535 encoded bytes. The node builds an independent typed list before awaiting publish. Actual MQTT3/5 wire mapping remains a transport-integration responsibility; a fake receiving the list does not prove broker support.

OnMessageAsync awaits the connection's PublishAsync with linked caller/node cancellation. Runtime drain therefore waits for the accepted outgoing processing operation. A failed/cancelled publication is not retried or replayed by the node. Transport exceptions are sanitized; encoding errors route through catch, and later messages may continue. Shared nodes retain their individual topic settings. The runtime's read-only binary ownership contract still applies; caller mutation of an existing buffer is not supported. No durable outbound queue exists. The private fake in MqttOutputTests records copied packets and cooperative completion/cancellation only; actual broker acknowledgements, delivery/reconnect/TLS/retained-message guarantees were not exercised.

## MQTT input — task 2.4

An mqtt-in node is an INode source, with a required ordinary topic filter, requested QoS 0/1/2 and decode=binary by default. Startup takes a shared connection lease and registers a local subscription before awaiting the remote subscribe call, allowing a retained startup callback. The runtime starts sinks before sources. Receipts enter the source's own bounded mailbox via INodeContext.ReceiveAsync as raw BinaryPayload; decode/forward happens later on that node's sequential worker. The bridge copies transport bytes and snapshots metadata before acceptance because a transport may reuse its memory after ACK. The scheduler can then share that owned immutable buffer between branches.

Metadata: message.Topic and Properties mqtt.topic, mqtt.qos, mqtt.retain, mqtt.duplicate and an ordered mqtt.userProperties array. These represent transport packet values, not requested subscription QoS. Each matching source constructs its own envelope/properties. Local overlapping filters can deliver a packet to multiple source nodes; no cross-packet deduplication is promised. Binary passes bytes unchanged; text and JSON require strict UTF-8. JSON object/array/scalar/null roots stay JsonPayload. Empty JSON, invalid UTF-8 or malformed JSON raises a sanitized MQTT_DECODE source diagnostic; runtime catch may handle it and the worker remains usable.

Identical local filters share one remote subscription at the highest requested QoS. An unchanged maximum does not issue redundant SUBSCRIBE (which can otherwise provoke retained redelivery); a changed maximum updates it. The last local owner unsubscribes. Distinct filters remain distinct. Failed subscription startup removes the local registration/lease; failed unsubscribe reports status but does not resurrect a removed source. This does not prove remote broker state after failed operations.

The connection uses an internal ordinal MQTT topic matcher, rather than MQTTnet's helper, because the installed helper failed the empty-level single-wildcard regression. `+` matches exactly one level including an empty one; a final `#` matches zero or more remaining levels. A root wildcard does not match dollar-prefixed system topics; explicit system-prefix filters may. Filters are validated before registration; shared-subscription syntax is still rejected. MQTTnet's own wire/server behavior is neither altered nor certified by this host-side matcher.

A transport receipt is acknowledged once after all matching sources accept raw packets into their mailbox, **not after downstream processing or successful decode**. Thus a decode error can occur after ACK and route to catch without broker redelivery. Acceptance failure/cancellation withholds ACK; partial acceptance across multiple sources is possible. Unmatched stale receipts are ACKed/ignored. Subscription removal concurrent with an active receipt, saturated input backpressure and reconnect are task 2.5 evidence, not task 2.4 guarantees. The 39 source and 20 matcher tests use doubles; there is no broker/network/TLS proof in this task.
