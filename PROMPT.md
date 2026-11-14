# Prompt for the implementing GenAI

Copy everything below the line into the coding agent. Attach `ANALYSIS.md` next to it.

---

You are a senior .NET engineer. Build **FlowSharp**: a Node-RED-style flow engine on **.NET 11 (net11.0 only, no multi-targeting)** with a **Blazor Server** editor (HTML + Tailwind CSS + JavaScript modules) and a headless runtime. **A flow is a single YAML file** containing the graph (nodes + wires), the parameters, the connections and the node scripts **inline** (QBSharp now, other languages later via a `language:` field). A flow can **include** other YAML files. Read `ANALYSIS.md` first: it is the design; follow it unless you find a concrete technical reason not to, and then state the deviation and why.

## Environment and hard rules

- Windows 11, PowerShell. Repository: `D:\Dev\2026\IoTHub\FlowSharp`.
- **Configuration root: `D:\Configurations\FlowSharp`** (override with env `FLOWSHARP_CONFIG`): `appsettings.json`, `projects\<name>\flow.yaml` (+ included YAML files next to it), `secrets\`, `pki\`, `state\`, `backups\`. A sample exists: `D:\Configurations\FlowSharp\projects\demo-plant\{flow.yaml, connections.yaml}` — use it as the reference fixture. Do not overwrite existing files without a backup in `backups\`.
- **Build output** (`bin`, `obj`), reports and logs go to `D:\Dev\BuildArtifacts` (`Directory.Build.props`, per-project paths). Never write logs, reports, scratch files or `.nupkg` into the repository.
- **Local NuGet feed `D:\Dev\NuGetLocalFeed`** is the only local source; `dotnet pack` output goes there; a content change needs a new version `x.y.z-net11-preview.n`. Never delete from the feed or from BuildArtifacts: move to `D:\Dev\BuildArtifacts\trash` and report.
- QBSharp: package `QBSharp.Core 0.7.0-alpha.4` in the feed (currently **net10.0**; a net11 app can reference it; do **not** retarget or modify QBSharp). Source for reading only: `D:\Dev\2026\MarcoSoft\Screen9\src\QBSharp.*`; docs in `...\Screen9\docs\qbsharp` (USAGE "Embedding", SPEC, ARCHITECTURE). The CLI `qbs run file.bas` is installed and handy for quick language checks. Use the real API (`ScriptEngine`, `CreateSession`, `ScriptSource`, host function registration). If something assumed in `ANALYSIS.md` does not exist, adapt and record it in OPENPOINTS.md.
- Do not publish anything (nuget.org, marketplaces) and do not install global tools/extensions without asking. If you need Tailwind CLI, Mosquitto, an OPC UA simulator, Azurite, say so and ask; use test doubles first.
- Licence MIT, `Copyright (c) 2026 Marco Parenzan`, in LICENSE and package metadata of every project.
- Code, comments, docs, commit messages in **English**. Do not commit or push unless asked.

## Design essentials (details in ANALYSIS.md)

- **Flow YAML:** `schema`, `name`, `include`, `params`, `connections`, `nodes[]` (`id`, `type`, node settings, `wires` = one list of target ids per output port, `code` for script nodes, `language`, `limits`), optional `ui` (node positions). Parameters in scripts via `Param.Get(name, default)` — never textual substitution into code. In non-script fields: `${params.x}`, `${env:NAME}`, `${secret:file}`; resolved at load, never written back, redacted from logs/UI.
- **Includes:** list of strings or `{file, as, params}`; relative to the including file, confined to the flows root, depth ≤ 8, cycle detection, id/connection collisions are errors unless `as:` namespaces the node ids (`ns/id`); include params are defaults overridden by the includer. v1 may limit includes to merging `connections`/`params`/`nodes`; decide sub-flow entry/exit semantics and document it.
- **Script nodes:** the inline `code` is wrapped by the host as `Sub Run(msg) … End Sub` (QBSharp rejects a top-level `Return`), parsed once per node, invoked once per message so step budget and timeout are per message. **Verified QBSharp quirks:** `x Is Nothing` is a syntax error (use `x = Nothing`); reading a missing JSON key raises an error (use `msg.Payload.Keys.Contains("k")`, and provide `Has(obj,key)` / `Get(obj,key,default)` helpers).
- **Bindings:** `msg`, `Send(port,msg)`, `NewMsg`, `Clone`, `Has`, `Get`, `Json`, `Bytes` (base64/hex/text, Length/Slice/Concat, Read/Write Int16/32/64/Single/Double LE|BE, Crc16/Crc32, Gzip/Gunzip), `Param`, `Context`, `Log`, `Status`. No `Ui`, no process execution, no raw network; `File/Directory` only within configured roots.
- **Runtime:** per-node bounded mailbox, one message at a time per node, `dropOldest`/`block` policy, clone on fan-out (binary buffers shared, never mutated in place), max-hops guard, `catch` for node errors, shared ref-counted connections with reconnect (exponential backoff + jitter) and status events. In-memory delivery; Event Hub checkpoints after downstream completion.
- Payloads: `JsonPayload` / `BinaryPayload` / `TextPayload`; in scripts JSON → `DynamicRecord`/`List`, binary → `byte[]`, text → `String`.

## Deliverables, in order — stop at each gate and report

**Gate 0 — Spike (console app, no UI, no real brokers).** Prove with `qbs` core: wrapping `code` as `Sub Run(msg)`, per-message invocation (parse once), JSON mutation, binary (`byte[]`, `Bytes.ReadInt32` BE, `ReadSingle`), `Send` several times, async host function, cancellation, step limit and timeout per message, script error without killing the host, state between calls (globals vs `Context`). Measure latency/throughput (1k, 100k messages) and memory. Load `demo-plant/flow.yaml` with a first YAML loader and resolve its include. Report numbers and open questions.

**Gate 1 — Core + Flows + Runtime:** flow model and YAML loader (YamlDotNet) with schema validation, include resolver, interpolation, error messages with file/line/column (also mapping QBSharp parse errors back to the YAML line of the `code` block); scheduler with mailboxes; connection manager; script host abstraction `IScriptEngine` with the QBSharp adapter; context stores (optional persistence in `state\`); `inject`, `debug`, `script`, `catch`, `status`, `comment`; YAML round-trip writer for the editor (state clearly whether comments survive). Unit tests including binary helper edge cases (empty buffer, out-of-range, endianness).

**Gate 2 — Connectors, strictly in this order**, each in its own project with a test double plus skippable integration tests:
1. **MQTT** (MQTTnet): `mqtt-in`, `mqtt-out`; v3.1.1/v5, TLS/client cert, LWT, QoS, retain, auto-reconnect; payload **binary by default**, `decode: json|text|binary`.
2. **OPC UA** (OPC Foundation client): `opcua-subscribe`, `opcua-read`, `opcua-write`, `opcua-browse`, `opcua-call`; keep-alive/reconnect, security policy/mode, certificates under `pki\`, anonymous/user/certificate identity, `DataValue` → `{value, quality, sourceTs, serverTs}`.
3. **HTTP**: `http-in` (Kestrel, separate port), `http-response` (correlation id), `http-request`.
4. **Folder**: `folder-watch` (created/changed/renamed, glob, debounce, stable-file detection, watcher-loss recovery), `folder-read`, `folder-write`, `folder-move`; confined roots, reparse points not followed.
5. **Event Hub Processor**: `eventhub-processor` (+ Blob checkpoint store), consumer group, checkpoint after downstream handling (at-least-once, documented), metadata → `Properties`, optional `eventhub-send`.

**Gate 3 — Blazor Server editor:** canvas editing the YAML model (SVG wires, HTML nodes, JS module for drag/zoom/pan/wiring/undo), property forms from node schemas, Monaco (local) for script nodes with QBSharp diagnostics, raw YAML tab, include groups, Test pane (inject json or hex-binary event into a node, sinks mocked), SignalR debug/status/log sidebars (truncate; binary as hex+ASCII), deploy = validation + include resolution + parse all scripts → atomic write with backup → reload the flow. Tailwind via the standalone CLI (no Node at runtime). Localhost by default; auth + HTTPS if exposed. **Actually run the app and open it in a browser; if you could not, say so — never claim the UI works untested.**

**Gate 4 — Hardening and docs:** soak test (100k messages through a 5-node flow, stable memory), reconnect tests per connector, redaction tests, `README.md`, `USAGE.md` (**installation first**), `ARCHITECTURE.md`, `ROADMAP.md`, `OPENPOINTS.md`, updated at each gate.

## Quality bar

Nullable enabled, warnings as errors, analyzers on. Async everywhere with `CancellationToken`, no `.Result`/`.Wait()`, no unobserved fire-and-forget. `IAsyncDisposable` for connections. Small documented public contracts, immutable messages where possible. Structured logging (`ILogger`); no secrets or full payloads at Information level. Run `dotnet build` and `dotnet test` and paste the real summary at each gate.

## How to report

At every gate: what was built, what was tested and how, what failed, what was skipped or untested, deviations from `ANALYSIS.md`, open questions. Be faithful. Ask before any irreversible or outward-facing action (publishing, global installs, deleting, overwriting configuration).

Start with Gate 0 now.
