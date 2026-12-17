# Open points

## 2026-11-14 — scheduler rounds prototype, Step A not closed

Chosen sequential round execution to establish deterministic ordering without parallel scheduling complexity. Simulated DrainAsync drives frozen mailbox batches; real workers remain unchanged. No YAML schema changes.

Review fixes implemented: simulated Block queues are unbounded as requested; DropOldest remains bounded. Removed SIMULATED_BACKPRESSURE and reference-keyed ordering metadata; ordering belongs to each queued item. Event chain budgets reset at each DrainAsync entry and no longer share the time-port guard. Added regressions for 1500 independent drains at one instant and 600 injections before draining. Simulated queue memory is intentionally unbounded. Current latches/time triggers remain immediate, not a single queue. Steps B (real scheduler) and C (next due/snapshots) not implemented. No existing tests modified or deleted. Closure verification: Debug and Release each 613 passed, zero failed, one known HTTPS skip; six scheduler tests passed. Browser first failed because run-editor-e2e.ps1 selected obj/Debug/refint/FlowSharp.Web.dll instead of an executable build. Restricted selection to bin/Debug with runtimeconfig.json; unchanged browser assertions then passed 16/16. No tests deleted or weakened. Steps B and C remain unimplemented.

## Web editor and embedded mode (2026-11-14, branch `web-editor`, not pushed)

Implemented: `FlowSharp.Editor`, `FlowSharp.Web` (Development and Embedded modes), tests and a real-browser check. Chosen without discussion (the user was away), to be reviewed:

- Plain Blazor Server + SVG/HTML canvas, own small JS; Monaco Editor (requested by Marco) only for script code, in a dialog, served locally (no CDN); no third-party graph library. Monaco adds 4 MB of committed files (wwwroot/lib/monaco); no completion/diagnostics from the QBSharp/PySharp engines yet (language server is future work). Styling: Tailwind CSS v4 (requested by Marco), built by `build-css.ps1`, output committed. Table class is `data` (Tailwind's `grid` utility would override table display).
- A project is a folder with `flow.yaml`; only the root file is edited visually, includes show as blocks and are edited in the YAML tab.
- Editing the YAML tree loses comments on save (a backup of the old file is kept).
- No authentication. Development is loopback-only; Embedded is open on whatever interface `--urls` gives, read-only by default.
- `ConnectorOptions` is copied from the console host; `FlowSharp.Host` does not use `FlowSharp.Web`/`FlowSessionManager`. To unify later.
- Embedded read-only dashboard shows no payloads by default.

Verified: 599 tests pass (1 skipped); editor e2e in headless Edge 14/14 (screenshots viewed); Embedded checked with a real server and Edge screenshot, `/healthz` 200 and `/api/projects` 404.
Not verified: drag-and-drop from the palette (click-to-add is tested), other browsers, touch input, Raspberry/linux-arm64, large flows (performance), concurrent editors on one project beyond the Save conflict check.

## Step 5 numeric-script closure (2026-11-14)

YAML script-step, production language factory and shared numeric binding validation are implemented. Debug and Release full builds: 0 warnings/errors; unfiltered suites each: **510 passed, 0 failed, 1 known HTTPS skip**. This adds 41 tests above the 469 baseline. Final preview.7 TRX: BuildArtifacts/FlowSharp/test-results/step5-preview7-{debug,release}; every run logged through Log-TestRun.ps1. Local-only restore with ops/NuGet.Config was reconfirmed. Source version is 0.2.0-net11-preview.7; no package was packed. No new failures in this YAML increment.

The real YAML-loaded Python/MATLAB/QBSharp PID/plant loops (kp=2, ki=1, kd=0) compare 201 samples within absolute tolerance 1e-10; repeated/reversed-order traces are exactly equal. Production scalar conversion, invalid YAML, flow-time inheritance, disabled-state preservation/input latching/resumed gap, two manager sessions and real-clock nonzero progress/grid are tested. Earlier dependency failures and test-fixture diagnostics below are historical; required packages are now present. No interpreter sources or adapter packages were changed.

Remaining limits: only finite numeric scalar state/messages/outputs; periodic scripts only (no NextIn); undeclared workspace variables cannot be removed and must not be used as persistent model state; snapshot portability/hostile-script enforcement not certified. maxSteps is not supported. PySharp/MatSharp cannot interrupt a running script; timeoutMs and stop are not bounded for them. QBSharp cancellation capability is forwarded, but no hostile/infinite-loop shutdown guarantee was measured. Real-clock tests establish progress and scheduled timestamps, not timing accuracy. Host/CLI wiring remains unchanged; fluent API and editor were not started. No full ecosystem gate, pack, push, global installation or external configuration changes.

### Initial dependency failure (historical)

The actual `PySharp.CodeSharp 0.1.0-net11-preview.1` package requires `PySharp.Interpreter >= 2.6.1-net11-preview.4`, but the local feed restore found only preview.2 as its nearest version. `MatSharp.CodeSharp 0.1.0-net11-preview.1` requires `MatSharp.Interpreter >= 0.1.1-net11-preview.7`, but the feed contained preview.3. Restore failed with NU1102; no downgrade or adapter repack was performed. The new foundation therefore references CodeSharp only and accepts a caller-supplied language and scalar converter. Real-interpreter test drafts were moved to BuildArtifacts/trash/FlowSharp-step5, not treated as passing tests.

The bridge has no YAML registration or Host integration yet. Tests use a double, not real engines. PID equivalence, declaration-order independence, real clocks and time participation need new bridge-specific integration evidence. CodeSharp cannot remove workspace variables; undeclared persistent model state remains prohibited by contract, not enforced. `maxSteps` is not supported. For engines without cancellation, timeouts do not interrupt execution or bound disposal. Existing event scripts are unchanged.

Baseline before integration: Debug 469 passed, 1 known HTTPS skip. A deliberate state-restoration mutation produced 2 failed / 2 passed contract tests, then was restored. No full ecosystem gate was run. The sub-agent could not start because the workspace exceeded its 500 MB copy limit.


## Language engine step 4: time participation (2026-11-14)

- **Second intermittent timeout in a full run under load:** `TransportIntegrationTests.Tls_custom_ca_pfx_client_and_missing_client_rejection(protocol: "3.1.1")` (6 s) in the Debug run, while another process kept the CPU at ~82-87% (FlowSharp.Tests took 2 m 40 s instead of ~25 s). Like the one recorded below, it uses only the MQTTnet transport and never `FlowRuntime`. Isolated it passes 6/6 but takes 4-5 s instead of under 1 s (certificate/TLS setup is CPU-bound), so it sits close to its deadline; the full MQTT suite passed 221/221 twice under the same load. Consistent with a fixed-deadline test starved of CPU; not investigated further. The suite should be run on an idle machine for closure evidence.
- Only components can be toggled at runtime; subgraph/flow/session values are fixed at load or session creation.
- Only one recovery policy: skip and keep the original grid. No replay of missed activations, no "restart the period at re-enable" option.
- Time participation does not apply to event-driven nodes or to `inject.intervalMs`.

## Language engine step 3: sessions (2026-11-14)

- **Intermittent test failure observed once:** `TransportIntegrationTests.Failed_subscriber_no_ack_disconnects_and_observer_exceptions_are_isolated(protocol: "5")` timed out (5 s) in a full Release run while the machine was loaded (the Debug suite of the same run took 1 m 17 s instead of ~25 s). The test uses only the MQTTnet transport and an in-process broker, never `FlowRuntime`. Not reproduced in 8 isolated runs and 4 full MQTT suite runs. Root cause not investigated; it looks like a timing wait under load, like the OPC UA flake noted above.
- No `Completed` state; no per-component pause (time participation policy); no state snapshots.
- The Host still creates a single `FlowRuntime` directly; it does not use `FlowSessionManager` yet (that comes with the hosted service for the Blazor host and the CLI).
- Pause/resume with the real clock is tested with real timers (tolerances of 50-250 ms on an interval of about 100 ms).

## Language engine step 2: time (2026-11-14)

- `inject.intervalMs` still uses `Task.Delay` (machine clock): it does not follow a simulated clock. `inject.once` now fires inside StartAsync (before the first instant); existing tests unchanged.
- No time participation policy, no late-message policy beyond stamping on entry. (Session-level pause/resume of the clock exists since step 3.)
- Scripts cannot be time-driven yet (no step entry point in the engines). Only the built-in `pid` and `first-order` are step components.
- The Host has no simulated mode; `run` uses the real clock. Simulation is available through the library API (`FlowClock.Simulated` + `AdvanceAsync`).
- Real-clock test asserts only progress (>= 20 activations, rising output), not timing accuracy.

## Language engine step 1 (2026-11-14)

- Edge behaviours: only `forward` exists. Other types load and then fail at start (`EDGE_TYPE`). Stateful edges (delay, buffer, filter) need their own worker/state; not designed yet.
- Migrated flows keep port names `out1`..`outN`; meaningful names must be set by hand or later in the editor.
- `migrate` loses YAML comments (writer limit). The external demo-plant fixture was **not** migrated; tests and the Host smoke used copies under BuildArtifacts.
- Scripts still address outputs by index (`Send(1, msg)`); `Send("name", msg)` is not implemented.

## Independent re-verification (2026-11-14)

Debug and Release builds: 0 warnings/errors. Release suites: all pass (HTTP 24+1 skipped, Folder 34, MQTT 221, OPC UA 25, Core 101, Spike 16). Debug: **flaky OPC UA test** `FoundationTests.Untrusted_server_rejected_by_default_and_recorded_only_in_temp_pki` failed in 3 of 5 runs (`Assert.NotEmpty` on the client PKI `rejected` folder: the rejected certificate is not always written before the assertion, probably a race). Unrelated to HTTP/Folder; root cause not investigated. TRX: BuildArtifacts/FlowSharp/test-results/verify-{Debug|Release}.

To do: HTTPS host-managed certificate on Windows (incl. client-certificate handshake); Event Hub connector (not started).

## HTTP and Folder closure — current coordinator execution

Final builds after Host demo fixes: full Debug/Release solution exit 0, 0 warnings/errors. Unfiltered suites each exit 0: **421 passed, 0 failed, 1 skipped** out of 422 (HTTP 24/0/1, Folder 34/0/0, MQTT 221, OPC UA 25, Core 101, Spike 16). TRX under `D:\Dev\BuildArtifacts\FlowSharp\test-results\http-folder-final-debug` and `http-folder-final-release`. These are new current execution results, not prior sub-agent results.

HTTP loopback Kestrel/HttpClient tests exercise JSON/text/binary runtime transform/response, 504, 1 MiB exact/over-limit fixed+chunked bodies, non-JSON decode error, 404/405, duplicate/unknown/expired ids, API-key authentication, concurrency 503, block/dropOldest, outgoing wire headers/redirects/timeouts/response limits. Four added loader cases reject literal credential headers with file-marked redacted errors, resolve env references, preserve normal missing-env failures and load HTTP/Folder flat fields.

HTTP HTTPS test `HTTPS_uses_confined_certificate_and_outbound_default_rejects_self_signed` is skipped on Windows. Schannel cannot use the test's ephemeral imported private key; file-based TLS intentionally refuses Windows rather than write persisted keys outside artifacts. Host-managed ServerCertificate exists but handshake was not verified. Outbound client certificates and HTTPS validation are not proven on this machine; only HTTP wire behavior is. No unsafe TLS bypass exists. Literal routes only; arbitrary secret-header names are not automatically classified as credentials (standard auth/cookie/token/key/secret/password names are). Dynamic headers require operator care.

Folder tests use unique BuildArtifacts directories and exercise >1 MiB/boundaries, strict decoding, slow writes/stability, changes/renames, periodic rescan after silent watcher loss/recreation, bounded event overflow, lifecycle cancellation, trusted-root aliases, real Windows junctions/file+directory symbolic links, traversal and unusual names. Real E2E is watch→read→C# transform→atomic write→move. Tested deletion after observation and Windows read-sharing protection, not forced mid-stream unlink; no privileged directory-replacement/hard-link attack, power loss or prolonged soak. Transient changes may be lost; per-file observation state grows with directory population. No durable/exactly-once guarantee.

Host integration review found empty Folder-root configuration should not block flows without Folder nodes; factory construction is now conditional. Additional synthetic demo smoke first failed MQTT_CONFIG because it prepared real transport settings before mocking; demo-only connector preparation now excludes real connection definitions. Repeated Release demo on external demo-plant exited 0: valid sink deliveries 2, invalid-input 1, decoded binary 1. It is a synthetic mock smoke, separate from the two real connector integration demonstrations. Normal loader/transport validation remains strict. External files were not changed.

Substantive HTTP Class1/UnitTest1 were renamed HttpNodeFactory/HttpFlowTests. Sub-agent unused scaffold templates were moved to BuildArtifacts/FlowSharp/TemplateTrash. No Event Hub work, external configuration writes, commit/push/publish/pack/global installation. Platform HTTPS gap prevents claiming every requested feature is fully verified.

## OPC UA closure — current coordinator execution

Final full solution builds Debug/Release: exit 0, 0 warnings, 0 errors. Final unfiltered tests each exit 0: **363 passed, 0 failed, 0 skipped** (25 OPC UA, 221 MQTT, 101 Core, 16 spike). TRX under `D:\Dev\BuildArtifacts\FlowSharp\test-results\opcua-close-debug` and `opcua-close-release`. These counts belong to the coordinator's current runs after final code fixes, not prior sub-agent runs.

New real Foundation integration exercises reads/writes of double/int/string/datetime/ByteString/array, uncertain/bad DataValue, monitored changes, browse, method calls, None/Basic256Sha256 and anonymous/user/certificate identity, untrusted server rejection in temporary PKI, keepalive recovery/restored items, timeout/no replay and server stop initiated while SlowWrite is blocked followed by restart/no replay. The stop/write test admits that timeout or connection loss can end the call: it does not distinguish transport error from server shutdown timeout, nor guarantee that the old server did not apply the write. The restarted fixture has zero write invocations and no replayed value.

Actual demo fixture loaded read-only: in-memory endpoints/credentials plus readback nodes; real loopback MQTT→QBSharp scale→real OPC UA write yields 77 from 25, followed by OPC UA read into debug. All included external file bytes are asserted unchanged. Test PKI is unique beneath BuildArtifacts, never the external configuration PKI.

Initial sub-agent verification had two failures: duplicate disconnect at final lease release and demo MQTT protocol value parsing. Coordinator fixed idempotent disconnect and explicit string protocol in test override; OPC tests passed, then both full suites passed after adding stop-inflight and ByteString mapping checks. Sub-agents hit tool limits; only final coordinator results establish closure evidence.

Known deviations/gaps: only None/Basic256Sha256 are supported (additional policies rejected); synchronous Foundation service calls are wrapped with Task.Run and notification mailbox admission synchronously blocks an SDK callback. Cancellation of running service calls is bounded by SDK timeout, not immediate. Browse/call outputs are JSON, configured method arguments are static. No production load/starvation, long outage/queue-overflow wire measurement, external vendor server, production PKI/revocation/rotation, hostile-server security audit, durable history or process-crash guarantees were tested. Fake mailbox tests demonstrate runtime admission, not durable server delivery. No HTTP/Folder/Event Hub work, external fixture writes, pack/publish/global install/commit/push.

## MQTT closure — current execution (2026-11-13)

Full solution builds in Debug and Release exited 0 with 0 warnings/errors. Unfiltered test commands each exited 0: **338 passed, 0 failed, 0 skipped** (221 MQTT, 101 Core, 16 spike). These are current execution results, not sums of prior filtered runs. TRX files: `D:\Dev\BuildArtifacts\FlowSharp\test-results\mqtt-close-debug` and `mqtt-close-release`.

All in-process wire/flow integration cases ran, including v3.1.1/v5, QoS 0/1/2, retain, wildcard/user properties, empty/1 MiB binary, manual QoS 1/2 ACKs, full-mailbox ACK delay, broker stop/restart restoring wildcard subscriptions, actual demo scale/binary/missing-value/non-JSON branches. Fake tests also cover block/dropOldest recovery and concurrent subscription removal during receipt. New QoS 1 tests suppress PUBACK, stop the broker during an active publish, verify failure, restart and count no automatic replay. QoS 2 in-flight loss/restart is not separately exercised; QoS 2 successful wire delivery and manual ACK are exercised.

Initial integration attempt: 38 passed, 2 failed. The new in-flight tests directly instantiated an unregistered connection, so recovery through ConnectionManager could not succeed. Corrected test setup to acquire a manager lease and observe manager status; both then passed, followed by both complete suites. No connector source modification was required for this closure.

Three empty Class1 files (MQTT/Core/Scripting) and two empty UnitTest1 files (MQTT/Core tests) moved, not deleted, under `D:\Dev\BuildArtifacts\trash\FlowSharp-mqtt-773452b905a348d0adfe9d39f01ef0ae`. Remaining spike UnitTest1 contains real tests and is retained. No external fixture or credentials changed; demo broker/settings and binary output are overridden in memory only, OPC UA sink remains mocked.

Limitations: actual TCP/TLS loopback traffic is verified, not an external broker or production network. User owns the external broker acceptance test. TLS 1.3, production PKI, revocation/rotation, long network outages, process crash/durable delivery and QoS 2 in-flight-loss/replay are not verified here. All other connectors remain outside this gate. No publish/pack/global installation/commit/push performed.

## Task 2.6 closure evidence

Existing TLS/protocol/LWT code and tests were inspected and executed; no new connector source was required. Ten selected wire tests ran successfully using MQTTnet servers in the test process, temporary certificates and loopback sockets, with no broker installation. Final Debug/Release selected suites each passed 310 tests (192 MQTT + 118 regressions), 0 failed/skipped; full builds exited 0 with no warnings/errors. TRX: `D:\Dev\BuildArtifacts\FlowSharp\test-results\task26-debug-final` and `task26-release-final`.

Real TLS 1.2 mutual authentication was exercised with a temporary custom CA and password-protected PFX; missing client certificate, untrusted root and hostname mismatch were rejected. LWT followed abrupt TCP loss for both protocols, including retained late-subscriber receipt and v5 duplicate user properties. CONNECT clean/session expiry/keepalive/test credentials were observed by the broker. This does not verify TLS 1.3, revocation infrastructure, expired certificates, certificate rotation, other broker implementations or production credentials. Remaining transport and flow integration tests were excluded, not counted as skipped/passed.

## Task 2.5 closure evidence

Recovery changes were already present on resumption; this session verified them rather than claiming new implementation. The 17 MqttRecoveryTests passed. Debug and Release solution builds exited 0 with 0 warnings/errors. Offline suites passed 300 tests each (182 MQTT, 102 Core, 16 spike), 0 failed/skipped. Only TransportIntegrationTests and FlowIntegrationTests were excluded. TRX: `D:\Dev\BuildArtifacts\FlowSharp\test-results\task25-debug-offline-final` and `task25-release-offline-final`.

Block policy delays acknowledgement until mailbox acceptance. DropOldest acknowledges the newly accepted packet while counting the evicted packet; that ACK cannot recover an evicted message. Multiple matching local subscriptions are not transactional: a later recipient failure prevents ACK but earlier recipients may already have accepted, so redelivery can duplicate them. There is no durable inbox or exactly-once downstream guarantee. Publish is never automatically replayed after uncertain completion. Deadlines require a cooperative transport. Real broker restart, wire ACKs, TLS and LWT remain unverified in this task.
 — Gate 1 closure

## Verified closure steps (2026-11-13)

The previously unverified credential-provider change now has full Debug/Release build and test evidence. Initial suites: 116 passed, 0 failed, 0 skipped in each configuration. Adding DemoPlaceholderProviderDoesNotAffectNormalLoaderOrProcessEnvironment produced 117 passed, 0 failed, 0 skipped in each configuration. After adding the million-message test, **final complete suites in both Debug and Release passed all 118 tests: 102 Gate 1 + 16 spike, 0 failures, 0 skips**, including the extended soak (no filter in these final runs). Builds had zero warnings/errors; all build/test commands exited 0. Final TRX evidence is under `D:\Dev\BuildArtifacts\FlowSharp\test-results\gate1-close-debug-final` and `gate1-close-release-final`; isolated measurement evidence is recorded below.

The actual command `dotnet run --project src/FlowSharp.Host/FlowSharp.Host.csproj -c Release --no-build --no-restore -- demo D:\Configurations\FlowSharp\projects\demo-plant\flow.yaml` exited 0. It loaded eight nodes, two files and two unopened connection definitions, and verified two scale sink deliveries, one invalid-input delivery and one decoded binary delivery. Credentials and MQTT/OPC UA transport nodes were explicitly mocked in that command only.

After final builds, demo was repeated with exit 0; console log: `D:\Dev\BuildArtifacts\FlowSharp\reports\gate1-demo-52252131cf1443919734c599f3afb5b6.log`. Strict validation log: `D:\Dev\BuildArtifacts\FlowSharp\reports\gate1-strict-validation-52252131cf1443919734c599f3afb5b6.log`. The fixture was rechecked against the approved two-line Set transformation of the original backup: unchanged except those approved edits.

A subsequent normal `validate` exited 1 with `connections.yaml(10,15): INTERPOLATION: Environment variable is not defined.` This is the expected strict failure, not a demo fallback. The new test uses a unique missing environment name, successfully loads via explicit placeholders, then verifies a fresh normal loader fails at the YAML source line and process environment remains unset. No real secrets are read by the demo provider and no environment/configuration credential writes occur.

## Decisions closed

1. **JSON bridge:** retain FlowSharp DynamicRecord/JsonBridge, no QBSharp.StandardLibrary dependency. Exact key/null/number/list/payload conversion semantics are documented in ARCHITECTURE.md, including JSON-root String retention and private binary script copies.
2. **Updates:** supported generic object-key assignment is Set(obj,key,value), with Has/Get for presence/defaults. Flow scripts must not use indexed assignment or set_Item. The original ambiguity is retained as a historical negative regression, not as the recommended syntax.
3. **Sub-flows:** plain recursive graph expansion only. `as` namespaces nodes/connections/local wires; parent and child wire explicitly using effective ids. No entry/exit marker nodes, hidden boundary nodes, separate scheduler or automatic port mapping. Other setting references (such as catch/status scope) must use qualified ids. Parameter precedence and sibling/root aggregation behavior are documented and tested.
4. **Writer:** comments/formatting are not preserved on graph rewrite. Every successful flow-writer commit creates an exact prior-byte backup; raw references/code remain unexpanded. Configure backupsRoot as `<config>/backups`. Writer is a raw YAML persistence service, not complete deploy validation.
5. **Context:** optional persistence uses atomic serialized per-file replacement. One active owner per file; no multi-process transactions/locking or encryption. State commits are not flow backup operations.
6. **Cyclic Block delivery:** full cyclic internal edges fail fast with CYCLIC_BACKPRESSURE, rather than waiting for a mailbox that may never be read. Catch delivery also fails fast if congested. This avoids the reproduced saturation deadlock but is not guaranteed delivery.

## Fixture backup

Verified original backup:
`D:\Configurations\FlowSharp\backups\demo-plant-flow-gate1-20261113-125548-00e2e3bca8234eed9bf31316933903f9.yaml`

Only the two decode-raw assignments were changed to Set(...); the expected textual diff was verified. No further configuration changes are made during closure. connections.yaml remains untouched.

## Measurement status

The isolated Release million-message test actually ran and passed (exit 0; one test, no failure/skip). Evidence:

`D:\Dev\BuildArtifacts\FlowSharp\reports\gate1-real-qbsharp-soak-1000000-20261113-133413-16b625f14b724bd2bc87ffb33a435c56.json`

TRX: `D:\Dev\BuildArtifacts\FlowSharp\test-results\gate1-million-isolated\marco_DESKTOP-KAD9IHR_2026-11-13_14_34_13_net11.0.trx`

Five nodes, bounded capacity 64 each, one inject source, three actual QBSharp scripts and a counting sink; no transport/persistent context. Delivered 1,000,000; actual successful interpreter calls 3,000,000; three scripts compiled/disposed; errors 0, dropped 0; checksum 500002500000. Measurement elapsed 16,027 ms including initialization, drains and endpoint GC. Allocated 18,226,249,376 bytes process-wide over the run (high transient allocation, not retained memory).

Every 100k messages was sampled after drain without forcing GC:

| Messages | Managed bytes | Working-set bytes |
|---:|---:|---:|
| 100,000 | 5,252,664 | 87,908,352 |
| 200,000 | 9,112,416 | 88,666,112 |
| 300,000 | 8,213,888 | 88,690,688 |
| 400,000 | 8,221,552 | 88,715,264 |
| 500,000 | 3,696,496 | 88,719,360 |
| 600,000 | 5,599,648 | 83,955,712 |
| 700,000 | 2,576,448 | 83,955,712 |
| 800,000 | 3,057,952 | 83,628,032 |
| 900,000 | 7,711,152 | 83,632,128 |
| 1,000,000 | 3,375,360 | 82,636,800 |

After forced GC, initialized managed memory was 1,774,808 bytes; completed-after-GC 2,337,320; disposed-after-GC 2,316,448 (541,640 bytes above initialized). Working set rose from initialized 70,418,432 bytes to a short near-flat band of 88.67–88.72 MB at 200k–500k, then declined to 82.64 MB at 1M. Managed interval readings oscillated with GC, rather than growing monotonically. There is a short working-set plateau but no long-duration retained-memory plateau measurement: **no production memory stability claim**. JIT/runtime/test-runner state is included; retention causes were not profiled. The 16-second JSON-only run does not prove connector/persistence/binary-soak behavior. Full-suite reruns have their own separate reports and must not be confused with this isolated sample.

## Remaining limits / untested

- Real brokers/connectors, certificate/TLS/reconnect behavior, HTTP/folder/Event Hub integrations, UI/browser/editor and deployment are not Gate 1 evidence.
- ConnectionManager ReconnectAsync is explicitly invoked by its owner; automatic transport-disconnect detection belongs to future connectors. Tests use fakes.
- Delivery is volatile. Fan-out queues targets in wire order; blocked first targets delay later targets. Catch congestion can lose an error notification and emits CATCH_DELIVERY_FAILED. Max-hops cannot make delivery durable.
- Drain is a quiescence barrier; future periodic/status-source emissions can occur after it completes. Stop producers for a permanent drain.
- Context Get+Set is not an atomic cross-worker increment. Process crash/power loss/multi-process state ownership and long-duration production soak have not been tested.
- Script closures passed to host, complete hostile-code isolation, synchronous host function preemption and direct binary mutation by custom CLR nodes remain unverified/out of scope. Scripts are trusted.
- Gzip/helper work is synchronous and bounded by documented conventions; not all large-input/native-resource edge cases have been exhaustively tested.
- Resolved definitions may contain credentials; use the safe display view. Debug observer payloads are intended for trusted consumers, not automatically redacted UI output. Script log/status text is suppressed for safety.
- Accurate multiline QBSharp mapping requires literal YAML blocks; folded/multiline quoted code is intentionally rejected.
- Successful ordinary writer/state commits are atomic but not a guarantee against power loss. Failed temp files and lock files are retained. Final tests retain their artifacts; earlier isolated development tests had cleanup code, which was removed before closure.

At Gate 1 closure there was no Gate 2 work, commit, push, publish, pack or global installation. Gate acceptance remains the user's decision.

## Task 2.1 — MQTT contracts/configuration

The user subsequently authorized proceeding with task 2.1. The folder already contained MQTT projects, transport, connection manager adapter, node factory, codec and integration tests. Those later-task implementations were preserved and not accepted as tested merely because they exist.

Initial build reproduced CS0103: missing MqttSchemas in MqttConfiguration.cs. Added immutable connection/TLS/will/node schema metadata and corrected configuration validation (keepalive range, full uint32 MQTT5 expiry, unknown LWT fields, credential combinations, client id, UTF-8 topics, certificate file/reparse confinement). Password without username is rejected instead of silently ignored by MQTTnet. Certificate password requires TLS and a certificate. Certificates are inspected for path safety only; their content is not loaded in task 2.1. A literal `$share/...` publish topic is allowed, while shared subscription filters remain unsupported.

Verification: full solution Debug and Release builds exited 0, 0 warnings/errors. Filtered MQTT ConfigurationTests: **33 passed, 0 failed, 0 skipped** in each configuration (23 new + 10 pre-existing). Release regressions: **102 Core/runtime/script tests + 16 spike tests passed**, including the real-interpreter soak; no broker. TRX directories under `D:\Dev\BuildArtifacts\FlowSharp\test-results`: `task21-debug`, `task21-release`, `task21-core-regression`, `task21-spike-regression`.

Final safe-filter solution reruns also passed in **Debug and Release: 151 passed, 0 failed, 0 skipped** (33 MQTT configuration + 102 Core + 16 spike). Final TRX directories: `D:\Dev\BuildArtifacts\FlowSharp\test-results\task21-debug-offline-final` and `task21-release-offline-final`. This is not an unfiltered full MQTT test run: transport/node/integration tests were excluded to avoid opening a broker.

The factory test supplied an existing ConnectionManager and a transport factory that would throw if invoked: transport creation count stayed zero. It proves preparation shares the manager without transport creation, not that lease acquisition/reconnect works. TLS paths use dummy files; a symlink pointing to another generated artifact was rejected. No real certificates/credentials/configurations were changed. `ops/mqtt-task21.example.yaml` is a new, non-executed configuration example with an empty node list; it was not copied into the external configuration root. USAGE/README now recommend safe test filters because pre-existing MQTT integration tests open a broker and pre-existing Host `run` wiring can connect to MQTT.

Task 2.1 limitations: no MQTT connect/publish/subscribe/TLS handshake/LWT delivery or broker was exercised; real-wire integration tests are deliberately **excluded by filter**, not reported as skipped/passed. Future task 2.2 must review the existing implementation. Raw MqttSettings can be constructed directly by trusted hosts; the canonical validated path is MqttConfiguration.Parse after FlowLoader. The typed parser cannot itself prove that a credential originated from an environment/secret reference; the loader enforces that provenance. It rejects empty/whitespace client ids; persistent sessions should explicitly configure a stable id rather than rely on the generated default. Keepalive 0 (disabled) is not supported by this configuration version. Connection diagnostics identify the YAML connection location and suppress raw values; field-level mapping remains supplied by the loader for its own checks.

Content version advanced to 0.2.0-net11-preview.2 for task 2.1; no package was produced/installed. At the end of task 2.1, task 2.2 and all later tasks had not been started; later resumption evidence follows below. No commit, push, publish, pack, global installation, artifact/feed deletion or external configuration writes.

## Resumption — task 2.2 verification and task 2.3 mqtt-out

At resumption the folder already contained MqttConnectionLifecycleTests, hardened connection/factory lifecycle code and a ROADMAP entry marking 2.2 complete. This session first reran all 23 lifecycle tests (0 failures/skips, no transport/network implementation) and then continued with the next unfinished task, 2.3. It did not rewrite MqttConnection, ConnectionManager or MqttNetTransport.

Task 2.3 added 37 MqttOutputTests using a private in-memory transport double. Source changes: MqttNodeFactory output checks require completed startup and reject disposed calls; QoS is revalidated before publish. MqttPayloadCodec now rejects malformed present user properties instead of silently discarding them. An absent mqtt.userProperties key or empty array is valid; explicit null/non-array/missing or non-string entry fields are invalid. Names/values retain order and duplicate names, reject NUL/invalid UTF-8 and are limited to 65,535 UTF-8 bytes. Binary payloads stay binary by default; text/JSON require matching explicit encode modes. JSON null encodes as the text bytes `null`. User-property arrays are snapshotted before awaiting transport completion.

Verified with the double: configured topic wins over message.Topic, fallback topic and empty binary work, QoS 0/1/2 and retain flags reach the transport contract, protocol 3.1.1/5 settings reach the double, 0/8/1MiB binary messages preserve bytes, invalid topic/payload/metadata fails without publication, send/drain waits for fake publish completion, caller cancellation and disposal cancel in-flight publication, transport failure is sanitized and not automatically replayed, and the next message succeeds. Two output nodes share one client but retain independent topics. Encoding errors route to runtime catch; the node continues. Input packet processing was not changed or newly tested as task 2.4.

Final full solution builds Debug/Release: exit 0, 0 warnings/errors. Final safe-filter test runs in each configuration: **211 passed, 0 failed, 0 skipped** = 37 new output + 23 lifecycle + 33 configuration + 102 Core/runtime/script + 16 spike. The Core suite includes the existing real-QBSharp soak; it is not an MQTT network soak. TRX: `D:\Dev\BuildArtifacts\FlowSharp\test-results\task23-debug-offline-final` and `task23-release-offline-final`; lifecycle baseline is under `task23-lifecycle-baseline` and the initial 30-case output run under `task23-output-debug`.

Limits: fake publish completion is a transport-contract test, not proof of real QoS handshakes, broker delivery, retain persistence, MQTT5 property wire encoding or TLS. Existing real-wire, input-node and integration test classes were excluded by filter, not counted as skipped/passed. Failed/cancelled outgoing messages are not durably queued or replayed. Binary buffers remain subject to the immutable runtime ownership contract; the double snapshots them for inspection. Live node-settings mutation is not a supported deployment mechanism, although QoS is defensively checked at publish. Publish waiting/recovery during a real disconnect, input/backpressure, TLS/LWT, real network and noncooperative transport shutdown remain later-task evidence.

Task 2.3 content version was 0.2.0-net11-preview.4; no package was produced or installed. Documentation records output semantics and safe filters. No broker, real transport, external configuration writes, commit, push, publish, pack or global installation. At that point task 2.4 and OPC UA had not started.

## Task 2.4 — mqtt-in and ordinary topic matching

Added 39 MqttInputTests and 20 MqttTopicMatcherTests. All transports are in-memory doubles; MQTTnet clients/brokers and existing real-wire integration tests are not started. The source test contexts deliberately separate raw mailbox acceptance from manual decoding; other tests use the actual FlowRuntime/QBSharp adapter with sink/catch nodes.

Implemented/hardened: the source bridge owns a byte-array copy before accepting transport data into the mailbox, protecting accepted packets from buffer reuse after ACK. Matching packet topic/QoS/user metadata is validated and copied; order/duplicate user property names remain intact. Explicit JSON decoding now first performs strict UTF-8 decoding, preventing invalid byte sequences from being tolerated until later JSON access. Binary accepts arbitrary/empty/1MiB frames; text uses strict UTF-8; JSON supports object, array, string, boolean and null roots. Invalid decode is reported as MQTT_DECODE at the source YAML location; no downstream normal forwarding occurs, scoped catch handles the failure, and the next valid message succeeds.

Shared filter changes: only the first subscription or a changed maximum requested QoS issues SUBSCRIBE. Removing a lower/equal owner does not re-SUBSCRIBE and potentially trigger another retained delivery; removing the highest owner updates the remaining maximum, and the last owner unsubscribes. Different/overlapping filters and their local receivers remain separate. Failed QoS upgrade removes the failed local recipient and releases only its lease; failed unsubscribe reports MQTT_UNSUBSCRIBE_FAILED while the source stays locally removed. Remote broker state after a failed subscribe/unsubscribe has not been proven.

Concrete initial failure: 35 input tests passed and one failed, because MQTTnet's TopicFilterComparer did not match `sensor//value` against `sensor/+/value`. A single-level wildcard must include an empty topic level. The host connection now uses a small local matcher for validated ordinary filters, with tests for empty/trailing levels, `#` matching zero remaining levels, ordinal/case-sensitive matching and the reserved dollar-prefixed root namespace. Shared subscription filters remain unsupported. This is a local routing correction, not a QBSharp/MQTTnet package modification or proof of broker-side conformance. Initial failing TRX remains in `D:\Dev\BuildArtifacts\FlowSharp\test-results\task24-input-debug-initial`; the corrected intermediate 56-test run remains in `task24-input-debug-corrected`.

ACK semantics are verified explicitly: the connection ACKs once after all matching source mailboxes accept the raw packet, not after decoding/downstream completion. A slow sink does not delay that ACK after source acceptance. Invalid JSON can already be ACKed, then go to catch. Acceptance failure/cancellation does not ACK; this can still leave partial fan-out acceptance if another source already accepted. Stale packets with no matching local receiver are ignored/ACKed. These facts are not durable/at-least-once downstream guarantees. Concurrent removal during an in-flight receipt and saturated backpressure/recovery remain task 2.5 work.

Verified retained-startup ordering: the fake emits a retained packet synchronously during SubscribeAsync, and the actual runtime routes it only to an already started sink. Reused property lists/transport buffers do not alter accepted messages; overlapping matching sources have separate envelopes and property data. Invalid input configuration is rejected before creating a transport. No fixture/secret/pki changes were made outside generated test evidence.

Final builds of the complete solution in Debug/Release exited 0 with 0 warnings/errors. Final safe-filter suites in each configuration: **270 passed, 0 failed, 0 skipped**, comprising 39 input + 20 matcher + 37 output + 23 lifecycle + 33 configuration + 102 Core/runtime/script + 16 spike. TRX: `D:\Dev\BuildArtifacts\FlowSharp\test-results\task24-debug-offline-final` and `task24-release-offline-final`. Existing input/output combined/backpressure/reconnect/wire test classes were excluded by filter, not counted as passed or skipped. The Core million-message script soak is a regression here, not a measured MQTT soak or network throughput claim.

Remaining: no actual MQTT3/5 subscription grants, QoS acknowledgements, broker retained semantics, transport reconnect, TLS, LWT, real network, noncooperative shutdown or production input soak. Packet metadata is the transport-reported QoS/retain/duplicate, not the source's requested QoS. Source ACKs are not Event Hub-style downstream checkpoints. Content version is 0.2.0-net11-preview.5; no package/commit/push/publish/global installation. Task 2.5 and OPC UA have not started.

## YAML numbers and connector settings (2026-12-17)

Fixed: `FlowLoader` created plain YAML numbers from `long`/`double`, so `GetValue<int>()` in the OPC UA, HTTP and Folder settings readers threw and a numeric setting loaded from a file was rejected. Numbers are now stored as parsed JSON. Test `YamlNumberTests`; full solution in Release and Debug: 0 failed, 1 skipped (Windows HTTPS). No package produced.

Seen while running a flow against a simulator, not fixed:

- In Host `run`, a failing node leaves nothing in the log; a `catch` node is needed to see it. `validate` did not report the connector setting errors that `run` reported.
- `folder-write` with `overwrite` on the same path, several times a second: one `FOLDER_IO` failure in one of two 90 s runs. Cause not investigated.
- QBSharp script nodes have no `Chr`, `vbLf`, `CStr`.
