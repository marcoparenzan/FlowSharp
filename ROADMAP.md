# Roadmap

## Scheduler rounds (2026-11-14)

Step A implemented: deterministic frozen event mailbox rounds for simulation, six new behavioral tests. Simulated Block queues are unbounded by the owner's decision; DropOldest stays bounded. Debug and Release: 613 passed, one known HTTPS skip; browser e2e 16/16. Step B real clock and Step C next due/snapshots not implemented. Existing state persistence is not a runtime snapshot.

## Web editor and embedded mode (2026-11-14, branch `web-editor`, not pushed)

Implemented: `FlowSharp.Editor`, `FlowSharp.Web` (Development and Embedded modes), tests and a real-browser check. Chosen without discussion (the user was away), to be reviewed:

- Plain Blazor Server + SVG/HTML canvas, own small JS; Monaco Editor (requested by Marco) only for script code, in a dialog, served locally (no CDN); no third-party graph library. Styling: Tailwind CSS v4 (requested by Marco), built by `build-css.ps1` from `Styles/app.css`, output committed, tool installed under BuildArtifacts\tools\tailwind (npm, local, nothing global).
- A project is a folder with `flow.yaml`; only the root file is edited visually, includes show as blocks and are edited in the YAML tab.
- Editing the YAML tree loses comments on save (a backup of the old file is kept).
- No authentication. Development is loopback-only; Embedded is open on whatever interface `--urls` gives, read-only by default.
- `ConnectorOptions` is copied from the console host; `FlowSharp.Host` does not use `FlowSharp.Web`/`FlowSessionManager`. To unify later.
- Schema 1 is not edited: the editor converts a schema 1 file to schema 2 in memory when it opens (same graph, shown as unsaved; Save writes it with a backup). The engine still reads schema 1 (existing tests and fixtures such as the real demo-plant use it); removing that is a separate decision.
- Embedded read-only dashboard shows no payloads by default.

Verified: 599 tests pass (1 skipped); editor e2e in headless Edge 14/14 (screenshots viewed); Embedded checked with a real server and Edge screenshot, `/healthz` 200 and `/api/projects` 404.
Not verified: drag-and-drop from the palette (click-to-add is tested), other browsers, touch input, Raspberry/linux-arm64, large flows (performance), concurrent editors on one project beyond the Save conflict check.

## Language engine step 5 — numeric periodic scripts implemented (2026-11-14)

Implemented script-step YAML with periodMs/state, shared binding validation and an optional production factory for PySharp/MatSharp/QBSharp CodeSharp adapters. Runtime remains interpreter-independent; event scripts and schema 1/2 regressions remain unchanged. State and outputs use finite numeric scalars; declared state is restored every activation, outputs cannot silently replay.

Full Debug and Release: **510 passed, 0 failed, 1 known HTTPS skip**; builds: 0 warnings/errors. This adds 41 tests above the 469 baseline. Real YAML PID/plant loops compare 201 samples at absolute tolerance 1e-10, with exact repeated/reversed-order equality. Script-specific time inheritance, disabled-input latching/resume, separate manager sessions and real-clock progress/grid are verified. State-restoration mutation evidence remains recorded.

Limitations: no matrix/structured values, NextIn from scripts, sandbox or workspace clearing; maxSteps is not enforced by CodeSharp, and PySharp/MatSharp running scripts cannot be interrupted. Host/CLI wiring, fluent API and editor were not started. No full ecosystem gate or package publication. Numeric step scripts are implemented in the embedding library; broader script semantics remain open in LANGUAGE.md.

## Gate 0 — accepted by the user

Spike established real QBSharp embedding, parse caching, message-boundary limits/state, JSON/binary binding behavior and first include loading. Original dictionary-index assignment ambiguity was reproduced. The external fixture was subsequently backed up and changed only to use Set(...) in decode-raw.

## Gate 1 — implemented and closure measurement executed

- Core flow/message/payload contracts and net11-only FlowSharp projects.
- Loader: schema, recursive string/object includes, namespaced graph merge, parameter scopes, interpolation, confinement and marked/sanitized errors.
- QBSharp adapter with FlowSharp JSON bridge, Has/Get/Set, Bytes, Param, scoped Context, NewMsg/Clone/Send and per-message limits.
- Runtime: bounded mailboxes, block/dropOldest, clone fan-out, max-hops, catch, status and common source/sink nodes; shared connection manager tested with doubles.
- Optional atomically persisted Context; raw YAML writer with conflict checks and exact backups. YAML comments are not preserved on rewrite.
- Real headless demo executed successfully with explicitly mocked credentials/transports. Normal validation remains strict; provider-isolation regression passes.
- Complete Debug/Release build and test verification performed; initial 116 tests and subsequent 117 after the new environment-isolation regression were green.
- ARCHITECTURE/USAGE documentation finalized, with complete Payload/sub-flow semantics and explicit writer backup/comment behavior.
- Isolated Release million-message real-interpreter soak passed: 1,000,000 sink deliveries, 3,000,000 successful script calls, 0 errors/drops, interval memory every 100k. Exact evidence and a qualified trend interpretation are recorded in OPENPOINTS.md; no production stability claim.
- Final Debug/Release complete verification was rerun after adding the extended soak test: **118 passed, 0 failed, 0 skipped** in each configuration (102 Gate 1 + 16 spike). Both regular and million-message tests are part of the suite; builds had 0 warnings/errors.

## Gate 2 — split into small tasks

Initial authorization covered task 2.1. The user subsequently requested continuation. On resumption task 2.2 was already recorded as completed and its 23 lifecycle tests were rerun successfully before proceeding to the next unfinished task, 2.3. Pre-existing transport/input/integration code is not accepted as verified merely because it exists.

- **2.1 — Contracts/configuration: completed.** Supplied the missing MqttSchemas, hardened typed configuration validation, added 23 configuration-only tests and verified 33 selected configuration tests in Debug/Release. MQTTnet 4.3.7.1207 is the existing dependency. Full solution builds succeed with 0 warnings/errors; Release Core/Spike regression tests pass (102 + 16). Final safe-filter solution tests in both Debug and Release passed 151 cases (33 configuration + 118 regressions), with 0 failures/skips. MQTT wire/node tests were excluded, not silently marked passed. No transport/broker was started.
- **2.2 — Shared MQTT connection: completed with cooperative fake transports.** Hardened shared disposal/startup cleanup, cancellation and sanitized lifecycle errors; public factory/transport signatures retained. Added 23 lifecycle tests, including 16 concurrent leases, last-reference cleanup, failure recovery, caller/owner cancellation, explicit reconnect, retry backoff and in-flight callback shutdown. Final safe-filter Debug/Release tests: **174 passed, 0 failed, 0 skipped** (23 lifecycle + 33 configuration + 118 regressions); full solution builds: 0 warnings/errors. No broker or MQTTnet transport was started. Detailed packet/backpressure/reconnect-network tests remain in later tasks.
- **2.3 — mqtt-out: completed with a fake transport.** Added 37 output tests; verified binary/text/JSON encoding, configured/fallback topic, QoS/retain, ordered duplicate user properties, awaited/cancellable publishing, shared output connections, runtime drain/catch and recovery. Hardened malformed metadata handling and output-node startup state, and revalidated QoS before publish. Final safe-filter Debug/Release suites: **211 passed, 0 failed, 0 skipped** (93 MQTT config/lifecycle/output + 118 regressions); builds had 0 warnings/errors. No broker or real MQTTnet transport was started. On-wire QoS/TLS/LWT remain unverified; task 2.4 evidence follows below.
- **2.4 — mqtt-in: completed with an in-memory transport.** Added 39 source/input tests and 20 local matcher cases. Verified binary-default and JSON/text decoding, metadata, owned transport buffers, matching/overlapping filters, shared subscription maximum QoS, unsubscribe/local cleanup, receipt acceptance/cancellation, scoped catch and retained startup ordering. Avoided redundant SUBSCRIBE calls when maximum QoS is unchanged. Replaced the local MQTTnet matcher after reproducing its empty-level `+` mismatch; MQTTnet itself remains unmodified. Final safe-filter Debug/Release: **270 passed, 0 failed, 0 skipped** (152 MQTT + 118 regressions), builds 0 warnings/errors. No broker was started; real packet delivery/reconnect/backpressure remain later evidence.
- **2.5 — Reconnect/backpressure: verified with cooperative fake transports.** On resumption the recovery fixes and 17 recovery tests were already present; all were rerun successfully. Full solution Debug/Release builds: 0 warnings/errors. Offline solution suites in both configurations: **300 passed, 0 failed, 0 skipped** (182 MQTT + 118 regressions), excluding only TransportIntegrationTests and FlowIntegrationTests. Verified forced recovery after receipt failure, early delivery cancellation before manager lock acquisition, subscription restoration, bounded readiness/publish waits, no publish replay, controlled exponential/capped jitter and partial-delivery duplicates. No broker was started.
- **2.6 — TLS/protocol/LWT: verified against MQTTnet in-process.** Existing implementation/tests required no source changes. Ten wire cases passed: CONNECT options for V311/V500 and clean true/false; abrupt-socket LWT for both protocols with retained late delivery and v5 properties; TLS 1.2 custom CA/PFX mutual authentication and missing-client rejection for both; untrusted-root/hostname rejection; sanitized connect/subscribe/publish failures. Final selected Debug/Release suites: **310 passed, 0 failed/skipped**; full solution builds: 0 warnings/errors. Remaining wire/demo/restart tests await 2.7.
- **2.7 — MQTT in-process integration: completed.** Complete suites exercise subscription/QoS/retain/wildcards/user properties, empty/1 MiB buffers, ACKs, broker restart and the real demo interpreter. Added missing-value branch assertions and QoS 1 in-flight loss/no-replay cases for both protocols. No external configuration modifications.
- **2.8 — MQTT closure: completed, awaiting user acceptance.** Current execution: full Debug/Release builds exit 0, 0 warnings/errors; unfiltered suites each pass **338 tests, 0 failed, 0 skipped** (221 MQTT + 101 Core + 16 spike). Removed two empty template tests and moved three empty Class1 files to BuildArtifacts/trash. Four concern documents updated. External broker validation belongs to the user; no external broker compatibility claim.

The user authorized continuous completion of remaining MQTT tasks. Stop now at MQTT closure. No OPC UA work has begun.

## OPC UA — implemented, closure executed; awaiting user acceptance

Added Foundation client connector and five node types, refcounted session, keepalive recovery/restored monitored items, security/trust/identities, typed payloads and timing/queue settings. Current coordinator execution: full Debug/Release builds exit 0, zero warnings/errors; unfiltered suites each **363 passed, 0 failed, 0 skipped** (25 OPC UA + 221 MQTT + 101 Core + 16 spike). Real in-process server exercises None/Basic256Sha256, identities, operations, restart recovery, stop during write/no replay and demo MQTT→77 F OPC UA write/readback. Fake tests cover node/session/payload/backpressure/redaction behavior. External config unchanged. Only two security policies and synchronous Foundation API adaptation are explicit limitations, detailed in OPENPOINTS. HTTP, Folder and Event Hub have not begun.

## HTTP and Folder — implemented with explicit HTTP TLS gap

HTTP followed by Folder were implemented and integrated into Host/Flows. Final coordinator Debug/Release builds exit 0 with 0 warnings/errors. Full unfiltered suites each: **421 passed, 0 failed, 1 skipped** (24 HTTP + 34 Folder + 363 existing regressions). HTTP request/response and Folder watch/read/transform/write/move demonstrations are real integration tests. Windows HTTPS file-key import is unsupported; its test is skipped and the host-managed certificate alternative remains unverified. Folder security checks reject traversal/reparse paths but do not eliminate privileged TOCTOU/hard-link attacks. Detailed evidence/gaps in OPENPOINTS. External fixture/config untouched; Event Hub not started.

## Language engine — step 1: named ports and explicit edges (2026-11-14)

Implemented: schema 2 (named input/output ports, edges as components with stable ids, `forward` edge type), single graph resolution for schema 1 and 2, runtime routing through edges with delivery port, explicit `migrate` command with backups and graph-equality check. 16 new tests (loader, routing to named ports, fan-out copies, nine invalid graphs, includes, refused edge types, wire ids, real demo-plant migration with identical QBSharp results). Full suite: **437 passed, 0 failed, 1 skipped** (the same Windows HTTPS skip). Host `migrate` + `demo` verified on a copy of the demo configuration. Plan and decisions: LANGUAGE.md.

## Language engine — step 2: time as an event (2026-11-14)

Implemented: logical and physical time on messages, session clock (real or simulated, deterministic `AdvanceAsync`), time-driven `IStepComponent` with explicit JSON state, latched inputs, periodic/one-shot activations and the freeze-compute-update-send instant semantics (order-independent), built-in `pid` and `first-order`, PID closed loop as the demonstration scenario. 10 new tests (closed loop convergence, determinism and declaration-order independence, cross-coupled order independence, intervals/sequence/stamps, one-shot requests, failing step, real clock, configuration errors). Debug and Release full suites: **447 passed, 0 failed, 1 skipped**; time tests repeated 5 times, identical. Semantics: LANGUAGE.md §4.

## Language engine — step 3: sessions (2026-11-14)

Implemented: `FlowSessionState` lifecycle on `FlowRuntime` (the session), pause/resume of the session clock (simulated and real, no catch-up after a real pause), idempotent `StopAsync`, `FlowSessionManager` (create, get, stop, stop-all, owns shutdown), independence between sessions of the same program. 8 new tests, stable over 5 repetitions. Full Debug suite: **455 passed, 1 skipped**. Release: one intermittent failure of an MQTT transport test that does not use `FlowRuntime` (timeout under machine load) in the first full run; not reproduced in 8 isolated runs and 4 full MQTT suite runs (221/221 each); recorded in OPENPOINTS. Semantics: LANGUAGE.md §1.

## Language engine — step 4: time participation (2026-11-14)

Implemented: `time: inherit|enable|disable` at session, flow, include entry (nearest wins, reaches nested includes), fragment and component; runtime `SetTimeParticipation` per component; skipped activations on the original grid, no catch-up, `TimeEvent.Resumed` and a gap-inclusive `Interval` on re-enable, one-shot components re-armed once; the real-clock loop no longer exits on an empty schedule. 14 new tests, checked with a mutation (policy forced to always-enabled: 6 tests fail). Full Debug suite: **469 passed, 1 skipped**, with one MQTT TLS transport test that timed out once under heavy external CPU load (not reproduced: isolated 6/6, MQTT suite 221/221 twice) — see OPENPOINTS. Semantics: LANGUAGE.md §4 "Time participation".

Next language-engine steps require separate user authorization: fluent .NET API, Host/FlowSessionManager and simulated CLI mode, Completed state, then the editor. Numeric script steps via the three CodeSharp adapters are implemented above; remaining time/script limits are in LANGUAGE.md.

## Host and samples (2026-11-14)

The Host registers `ScriptStepNodeFactory`: `validate` creates each `script-step` node (bad language, period, state or bindings are rejected before anything starts) and `run` executes them on the real clock; checked on the `script-loop` sample (48 debug-node messages in about 4 s with a 100 ms period, no errors) and with two rejected configurations. Six runnable samples with a simulated-clock runner are in `samples/`. Still open for the Host: using `FlowSessionManager`, a simulated-clock mode that prints payloads, and `Completed`.

## Later work — not accepted as complete

1. **To do — HTTPS on Windows:** verify a host-managed certificate (loaded programmatically, e.g. PFX with exportable/persisted key) against Schannel with a real handshake test; also test client-certificate handshake. Replace the skipped test only when it passes.
2. **To do — Event Hub connector:** implement following the HTTP/Folder pattern (doubles first, then integration evidence). Not started.
3. **To do — OPC UA flaky test:** `Untrusted_server_rejected_by_default_and_recorded_only_in_temp_pki` fails intermittently (rejected-certificate folder empty); see OPENPOINTS.
4. MQTT, OPC UA, HTTP and Folder await user acceptance; connector-specific integration evidence before real deployments.
5. Blazor Server/Tailwind editor, local Monaco, canvas editing/deploy validation and actual browser verification.
6. Extended hardening, real connector reconnect/redaction tests, crash testing and operational documentation.

## Explicit limitations / out of scope

No hostile-script sandbox, durable message queue, multi-process state coordination, clustering, Node-RED npm compatibility, other script languages in v1 or multi-user editor. Gate 1 graph expansion has no automatic sub-flow entry/exit semantics. Raw writer is not a complete deploy service. Stable memory is a measurement conclusion to establish, not a feature checkbox.
