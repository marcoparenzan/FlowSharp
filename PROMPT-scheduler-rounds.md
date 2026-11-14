# Task for another GenAI: one event queue, rounds per instant, snapshots (FlowSharp runtime)

You are continuing work on **FlowSharp**, a graph programming language on .NET 11. Repository: `D:\Dev\Science\FlowSharp`. Work on a **new branch** `agent/scheduler-rounds` created from the local branch `web-editor` (commit `b071be7` or later). Read first: `LANGUAGE.md` (§3, §4 and the sections "Activation model" and "The time port" and "State persistence"), `ARCHITECTURE.md`, `ROADMAP.md`, `OPENPOINTS.md`, and `src/FlowSharp.Runtime/FlowRuntime.cs`. The sections of `LANGUAGE.md` named above were verified against the code on 2026-11-14.

## Rules you must follow (the owner's, they override your defaults)

- Language: code comments, documentation, commit messages in English.
- Target `net11.0` only. No retargeting, no multi-targeting. Licence MIT, Copyright (c) 2026 Marco Parenzan.
- Generated output goes to `D:\Dev\BuildArtifacts` (bin/obj are already redirected there). No logs, reports or scratch files inside the repository. Scratch space: `D:\Dev\BuildArtifacts\tmp`.
- **Do not push. Do not publish** (nuget.org, Marketplace). Do not install global tools. Commit locally with the global git identity (never another address).
- NuGet: `dotnet pack` silently overwrites an existing version. A change in content needs a new version; check the local feed `D:\Dev\NuGetLocalFeed` first. You probably do not need to pack anything for this task.
- **Log every test run**: after each test/e2e run call `D:\Dev\Science\ScienceSharp\Log-TestRun.ps1 -Repo FlowSharp -What ... -Command ... -Result ...` with the real result. Never record a run as green if any test failed. Stop the web server (`FlowSharp.Web`, port 5180) before building: it locks the DLLs.
- Report faithfully: what failed, what was skipped, what you did not test. Keep README, USAGE, ARCHITECTURE, ROADMAP, OPENPOINTS, LANGUAGE up to date as you go.
- You cannot ask questions: when something is ambiguous choose the simplest option, and write the choice and the reason in `OPENPOINTS.md` under a dated heading so the owner can discuss it.

## Where things stand

Verified facts about the current runtime (do not trust this list over the code; check):

- Every node is a `Slot` with a bounded input `Mailbox` and one sequential worker (`WorkAsync` -> `INode.OnMessageAsync`). `SendAsync` looks up the edges leaving an output (`_routes`), clones the message per edge and writes it into the target mailbox. Outputs have no queue; edges have no state.
- Time-driven components (`IStepComponent`: `pid`, `first-order`, `script-step`) have no mailbox: messages are latched per input port (`StepState.Latch`), and they run only at instants scheduled in the `_schedule` priority queue. Each instant: freeze, compute, update, send (`ProcessInstantAsync`).
- Simulated clock: `AdvanceAsync` processes scheduled instants in order, then `DrainAsync` (a counter of messages accepted but not yet handled must reach zero) before the next instant. Real clock: `RealTimeLoopAsync` sleeps until the next scheduled instant and is woken by `Wake()`.
- **Time port (new, implemented)**: a node of those types with an edge on its reserved port `time` is trigger-driven: a message there calls `Trigger` -> `Schedule(node, Now, wake: true)`, and the activation carries it as `StepInput.Trigger`. Zero-delay trigger cycles are cut after `MaxRoundsPerInstant` (1000) with status `ZERO_DELAY_LOOP`.
- Consequence: event-driven nodes and time-driven nodes take **different paths**. Between independent event-driven nodes the order inside one instant is not specified, and in real time everything runs in parallel and unordered.

## The model the owner wants

1. **A message is an event with a delivery instant** (default: the current instant; optionally current instant + delay). A message **always goes to a queue**; the **clock/scheduler** decides when it is processed. Without time there is no propagation. A "time message" is not another type: it is a message delivered to the `time` port (produced by the clock when the port is unwired, or by an edge when wired).
2. A node is activated **only by the scheduler**, for one of two reasons: it has messages to process, or a timer it asked for has expired. Both can happen in one activation.
3. **Rounds inside an instant**: round 1 activates the nodes that have due messages/timers; whatever they send with zero delay goes to round 2 of the **same instant**; continue until nothing is due, then time moves to the next queued instant. Bound the rounds (reuse the `ZERO_DELAY_LOOP` idea; keep `MAX_HOPS`).
4. **Determinism**: inside a round, nodes may run in parallel (each reads only messages already delivered to it and writes into the queue for the next round), but the **order of messages arriving at a node** must be deterministic (for example by sender id, then send sequence). A simulated run must give the same trace every time, independent of machine speed and thread timing.
5. Time-driven components keep their current semantics (freeze, compute, update, send; one-step delay; time participation; `Resumed`).
6. Per-node state belongs to the node; edges are stateless. Persistence is a snapshot taken **between instants** (queues hold only future-timed messages).

## What to do, in this order. Stop after a step if it cannot be finished green.

**Step A: simulated clock only.** Make event-driven nodes receive their messages through the round-based scheduler when the clock is simulated. Keep the real clock behaviour unchanged for now. Keep `Mailbox` semantics where tests depend on them (`MailboxPolicy` Block/DropOldest, `CYCLIC_BACKPRESSURE`, `MAX_HOPS`, catch routing); if a semantic must change in simulation, document it in `LANGUAGE.md`. Add tests: (a) the same flow with independent branches produces an identical ordered trace over 50 runs; (b) chains of event-driven nodes finish inside the instant that produced them; (c) message order at a node with two senders is the documented deterministic order; (d) a zero-delay loop is cut and reported.

**Step B: real clock.** Use the same scheduler. Messages from connectors and `InjectAsync` / `INodeContext.ReceiveAsync` are stamped with the current instant and wake the loop. Preserve throughput expectations of the connector tests (MQTT, OPC UA, HTTP, Folder) and back-pressure. Move `inject.intervalMs` (currently `Task.Delay`) onto the clock, or document precisely why not. If Step B cannot keep the connector tests green, stop and report what blocks it; do not weaken tests.

**Step C: next due instant and snapshots.**
- Public read-only `TryGetNextDue(out DateTimeOffset)` (or equivalent) on the runtime: when nothing is due and nothing is queued, a host can sleep.
- Optional interface for nodes that keep state, e.g. `INodeState { JsonNode? SaveState(); void LoadState(JsonNode? state); }`. Implement it for the built-in time-driven components and for nodes that already hold state; others are stateless.
- `FlowRuntime.SnapshotAsync()` at quiescence: logical time, scheduled instants, per-node state and input latches, queued future messages, session state. `FlowRuntime` can be created from a snapshot. Connections (sockets, MQTT sessions) are not part of the snapshot and are re-created: state this limit.
- Test (simulated clock): run to T1, snapshot, dispose, restore into a new runtime, run to T2 — the output equals an uninterrupted run to T2 (use the `pid-loop` sample and a flow with a queued delayed message).

## Constraints

- Do not change the YAML schema. Do not remove schema 1 support (existing tests and fixtures use it). Keep public signatures that other projects or tests use, adding overloads instead of changing them.
- `FlowSharp.Web` / `FlowSharp.Editor` should not need changes; if you change something they use, fix them and re-run their tests and the browser e2e (`pwsh src/FlowSharp.Web/js-tests/run-editor-e2e.ps1`, needs a built `FlowSharp.Web`; expects 16 of 16 steps).
- Do not touch the vectors/matrices-in-`script-step` work, the editor styling, or Monaco: separate tasks.

## Acceptance

- `dotnet test src/FlowSharp.slnx` passes with **no failures** (baseline: 607 passed, 1 skipped, Debug) and the number of tests does not go down. Also run it in `-c Release` once at the end.
- The e2e still passes 16 of 16.
- `LANGUAGE.md` ("Activation model", "State persistence"), `ARCHITECTURE.md`, `ROADMAP.md` and `OPENPOINTS.md` describe what is now true: mark each part *implemented* or *not implemented*, and list limits and choices you made.
- Each step is its own commit(s) on `agent/scheduler-rounds`, message ending with your own attribution line.
- Final report: per step, done / partly done / not done; test counts before and after; every test you changed or deleted and why (deleting a test to get green is not acceptable without a written reason); what you did not test.
