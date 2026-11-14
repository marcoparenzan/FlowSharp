# FlowSharp — the language

## Scheduler rounds work in progress (2026-11-14)

Step A is implemented and verified on `agent/scheduler-rounds` (613 passed, one known HTTPS skip in Debug and Release; browser e2e 16/16). Simulated event nodes have no background worker: DrainAsync processes frozen mailbox batches, ordered by ordinal target id, ordinal sender id, then sender-local send sequence. Sends are delivered in a later round at the same logical instant; 1000 rounds bound zero-delay propagation. Real-clock workers are unchanged. DrainAsync remains an explicit scheduler entry point at the current instant for compatibility.

State persistence is unchanged: complete runtime snapshots are **not implemented**. Steps B and C are **not implemented**. Step input latches and time-port triggering still use their previous immediate routing path; this is not yet the unified queue model.

Simulated Block mailboxes are unbounded: mailboxCapacity does not limit them, because no background consumer can release capacity while producers wait. DropOldest retains its configured bound and discard accounting. Real-clock mailbox bounds and Block back-pressure remain unchanged. Queued items contain message, sender and sender-local sequence together. The event propagation limit is 1000 rounds per DrainAsync call (one delivery chain), not a cumulative limit per timestamp; independent drains at the same instant get independent budgets. The time-port loop guard has separate bookkeeping. MAX_HOPS remains enforced; CYCLIC_BACKPRESSURE remains available on bounded/cyclic routes but cannot arise from a full simulated Block mailbox. Memory use of simulated Block queues is not bounded.

FlowSharp is a graph programming language: stateful components, named ports, timestamped messages and time as an event. The YAML file and the (future) visual editor are two representations of the same program; the runtime executes the graph. This document records the semantics **as implemented**, the decisions taken, and what is still open. Connector details are in ARCHITECTURE.md.

Status legend: **implemented** (code + tests), **decided** (agreed, not yet built), **open** (to be decided).

## 1. Program, definition, execution

- **Implemented.** A program is a `FlowDefinition`: nodes, edges, connections, parameters. It is immutable. `FlowRuntime` executes one definition; each `FlowRuntime` instance is one independent execution (own mailboxes, context stores, workers).
- **Implemented (sessions).** `FlowRuntime` *is* one execution (the session; we kept the class and documented the equivalence instead of renaming it). `FlowSessionManager` creates and tracks independent sessions from a program: each has its own mailboxes, workers, Context stores, clock and schedule, so two sessions of the same `FlowDefinition` share nothing (tested: separate state and separate clocks; pausing one does not touch the other).
- **Lifecycle** (`FlowRuntime.State`): `Created -> Running <-> Paused -> Stopping -> Stopped`. `Stopped` is final: a stopped session is never restarted, create a new one. A start that fails leaves the session unusable; dispose it. `StopAsync` = dispose, idempotent, cancels in-flight work, disposes nodes, releases resources, and also works while paused.
- **Starting a host is not starting a flow.** The manager never starts a session by itself; the host decides when (user command, configuration, event, ...). The manager owns shutdown: disposing it stops every session, one failure does not block the others. A session's lifetime therefore depends on the manager, never on whoever observes it (a Blazor page or circuit that goes away does not stop it; tested by detaching the only observer).
- **Pause = suspend the session clock only.** While paused: no time-driven activation, logical time frozen (simulated: `AdvanceAsync` is refused; real: logical time is the real clock minus the paused time), event-driven nodes keep processing messages (stamped with the frozen time), step inputs keep latching, no state is changed. Pause does not suspend components or the session. Pausing during `AdvanceAsync` takes effect between instants (the current instant always completes).
- **Resume (real clock)**: no catch-up burst. Scheduled instants are shifted by the paused duration: the first activation after the pause comes one remaining period later, and the `Interval` it sees excludes the pause. **Resume (simulated)**: continues from the same logical instant.
- Program edits require a new session; there is no implicit hot update. Not implemented yet: a `Completed` state (a flow whose sources are exhausted), snapshot of state, pause/resume of a single component (the time participation policy below).
- Program definition, execution state (Context, mailboxes) and editor metadata (`ui:` keys, accepted and ignored by the runtime) are kept apart. Graphical position never influences execution order.

## 2. Nodes, edges, ports — schema 2 (implemented)

Nodes **and** edges are components with a stable id. Data always flows **node output → edge → node input**; there is no node-to-node link.

```yaml
schema: 2
nodes:
  - { id: src, type: inject }
  - id: split
    type: script
    outputs: [hot, cold]          # named output ports (index order: Send(1) = hot, Send(2) = cold)
    code: |
      If msg.Payload.t > 20 Then
          Send(1, msg)
      Else
          Send(2, msg)
      End If
  - { id: mix, type: debug, inputs: [a, b] }   # named input ports
edges:
  - { id: e1, from: src, to: split }                                        # a node with one port may omit it
  - { id: hot-edge,  from: { node: split, port: hot },  to: { node: mix, port: a } }
  - { id: cold-edge, from: { node: split, port: cold }, to: { node: mix, port: b } }
```

Rules:

- Default ports: one input `in`; outputs `out` (one) or `out1`..`outN` (`outputs: N`). Named lists replace the defaults. Port names are unique per node and contain no dot.
- An endpoint is a node id, allowed **only** when that node has exactly one port in that direction, or `{node, port}`. No implicit matching or broadcast. Node ids may contain dots, so `node.port` strings are not used.
- Edge ids share the identity space with node ids (no collisions). In included files edge ids and endpoints are namespaced like nodes (`ns/edge`).
- Edge `type` selects the edge behaviour plugin; `settings` configures it. **Only `forward`** (deliver unchanged) is implemented; any other type is loaded but **refused at start** (`EDGE_TYPE`), never silently forwarded.
- Fan-out: one output port with several edges delivers an independent copy on each edge, in edge order; mutations after `Send` do not reach already delivered copies.
- The runtime sets `FlowMessage.Port` to the input port the message arrived on (null for direct injection).
- Schema 2 forbids `wires`; schema 1 forbids `edges`, `inputs` and named outputs. Included files follow the root's schema (they may omit `schema`, not contradict it).

### Schema 1 compatibility and migration (implemented)

- Schema 1 files (`wires:` per node) still load and run unchanged. `FlowGraph.Resolve` is the single place where wires become `forward` edges, with ids `source.port--target.in` (`.2`, `.3` for a repeated target on the same port). The runtime only knows edges.
- `FlowSharp.Host migrate [flow.yaml]` converts the root file and every included file from schema 1 to schema 2: each wire becomes an explicit edge with the same id, so the graph is provably the same (the command compares the edge ids before and after and fails otherwise). Files are saved through `FlowWriter` (conflict check, exact backup in `<config>/backups`). YAML comments are not preserved; scripts, references and includes are copied as written. Port names stay `out1`..`outN`; rename them by hand (or in the editor) if you want meaningful names.

## 3. Events and messages

- **Implemented.** `FlowMessage` is the envelope: id, topic, payload (`JsonPayload`, `BinaryPayload`, `TextPayload`), properties, hop count, error, delivery port, **`LogicalTime`** and **`ReceivedAt`**. JSON payloads are cloned per branch; binary memory is shared read-only.
- **Implemented.** `LogicalTime` is the instant on the session clock. The runtime stamps it when a message first enters the graph (current logical time) and keeps it through clones and sends; a step at instant T sends outputs stamped T. `ReceivedAt` is the physical time at which the runtime accepted the message for its current destination (diagnostic only). The physical processing time is not stored.
- **Implemented.** The reserved time input is the `TimeEvent` (`Now`, `Interval`, `Sequence`) delivered to time-driven components; it is not a data port and cannot be wired.
- **Open.** A common `FlowEvent` base type (`NotificationEvent` / `TimeEvent`) as one queue type for nodes that react to both; today data and time take different paths (§4).

## 4. Time as an event (implemented, version 1)

### Session clock

`FlowRuntime(..., clock: FlowClock.Real())` (default; any `TimeProvider`) or `FlowClock.Simulated(start)`.

- **Simulated**: logical time moves only when the host calls `AdvanceAsync(until)` / `AdvanceByAsync(duration)`. Scheduled instants are processed in order; after each instant the runtime waits until every message it caused has been handled (quiescence), then moves on. A run is deterministic and independent of machine speed. `Now` ends at `until`.
- **Real**: each instant fires when the provider reaches it. The instant is the *scheduled* time, not the wake-up time, so periods do not drift; if processing falls behind, overdue instants are processed back to back (none is skipped). `AdvanceAsync` is refused.
- Nodes read the logical time through `INodeContext.Now`. Model logic must use it, not the machine clock. Connectors keep their own real-time needs (keep-alive, timeouts), which are explicit and separate.

### Time-driven components: read, compute, update

A component implementing `IStepComponent` is time-driven: `state(t+1), outputs(t) = f(state(t), inputs(t))`.

- **State** is explicit JSON (`InitialState`, then the state returned by each step). It belongs to the execution, can be cloned, and is the basis for future state snapshots.
- **Inputs are latched**: a message arriving on a data input is not processed; the runtime keeps the last message per input port.
- **Activations**: periodic (`Period`, first at the session start), one-shot on request (`StepResult.NextIn`, relative to the current instant), or once at the start (`FirstActivation`). All go through the session clock.
- **At each instant T**, for the components due at T, the runtime:
  1. **freezes** each component's inputs (messages latched before this point) and state;
  2. **computes** every step, each reading only its own frozen copy;
  3. **updates**: publishes the new states and schedules the next activations;
  4. **sends** the outputs, stamped T.

  Step (2) reads nothing written during the same instant, so **the order in which components are computed cannot change the result**. This is tested by computing two cross-coupled components in both orders and by loading the same flow with nodes and edges declared in reverse order.
- **Consequence**: an output produced at T reaches another time-driven component at its next activation after T (a one-step delay, as in discrete-time systems). Feedback loops between time-driven components therefore never form a zero-delay cycle.
- **`Interval`** is the logical time since *this* component's previous activation (zero at its first). A component with period 500 ms sees 500 ms, whatever the period of other components.
- Messages towards event-driven nodes (scripts, connectors, debug) are processed immediately, as before. In simulation they are processed within the instant that produced them (quiescence) and carry its logical time.
- Late messages: a message gets the current logical time when it enters; there is no rejection or reordering of "late" external messages in version 1. A message latched after the freeze of instant T is seen at the next activation.
- A failing step keeps its previous state, reports status `STEP_ERROR` and does not stop later activations.

### Built-in time-driven components (demonstration library)

| type | ports | settings | behaviour |
|---|---|---|---|
| `pid` | inputs `setpoint`, `measure` (must be declared); output `out` | `periodMs` (required), `kp` (1), `ki` (0), `kd` (0) | e = sp − pv; integral += e·dt; derivative = Δe/dt; out = kp·e + ki·integral + kd·derivative |
| `first-order` | input `in`, output `out` | `periodMs`, `tauMs` (required), `gain` (1), `initial` (0) | outputs y(t), then y += dt·(gain·u − y)/tau (explicit Euler) |

Numeric inputs are a JSON number or an object with `value`; a port that never received a message reads 0.

```yaml
schema: 2
name: pid-loop
nodes:
  - { id: sp, type: inject, once: true, payload: 1.0 }
  - { id: pid, type: pid, inputs: [setpoint, measure], periodMs: 100, kp: 2, ki: 1 }
  - { id: plant, type: first-order, periodMs: 100, tauMs: 1000, gain: 1 }
  - { id: scope, type: debug }
edges:
  - { id: sp-pid, from: sp, to: { node: pid, port: setpoint } }
  - { id: cmd, from: pid, to: plant }
  - { id: fb, from: plant, to: { node: pid, port: measure } }
  - { id: obs, from: plant, to: scope }
```

In 20 s of simulated time this loop settles within 2% of the setpoint; the same flow runs on the real clock unchanged.

### Time participation (implemented)

A time-driven component takes part in time events or not. Three values: `inherit`, `enable`, `disable` (`TimeParticipation`).

```yaml
schema: 2
time: disable                                   # flow level
include:
  - { file: parts/plant.yaml, as: plant, time: enable }   # subgraph (include entry)
nodes:
  - { id: pid, type: pid, inputs: [setpoint, measure], periodMs: 100, time: enable }   # component
```

- **Where it is set**: session (`FlowSessionOptions.Time`), flow (top-level `time:` of the file), include entry (`time:`), component (`time:`), and at runtime per component (`SetTimeParticipation`). Fragments may also have their own top-level `time:`.
- **Resolution**, most specific explicit value wins: runtime override > component > include entry (nearest first, the entry's value reaches nested includes) > fragment top-level > flow top-level > session default > **enable**. `inherit` (or no value) defers to the next level. The loader resolves the file part into `NodeDefinition.Time`; the runtime adds the session default and the override.
- **Disabled** means only that the component's time activations are suspended: due activations are skipped (not run, not queued, not counted in `Sequence`), the state is untouched, data messages are still received and latched. It is not suspending the component as a whole, and it is not pausing the session clock (logical time keeps moving). It applies to time-driven components only; changing the participation of an event-driven or unknown node is refused. A change applies from the next logical instant.
- **Re-enable**: no catch-up and no replay. A periodic component runs at its next instant on its **original grid** (so components with the same period stay aligned). That activation has `TimeEvent.Resumed = true`, and its `Interval` is the real logical time since the component's previous activation, **including the disabled time** (a component that integrates over dt can decide what to do with a long gap). Latched inputs from the disabled period are seen. A component driven only by one-shot requests (`NextIn`) loses its pending request while disabled; on re-enable it is activated once at the current instant (also `Resumed`) so that it can re-arm itself.
- **Contrast with the session pause**: pausing the clock freezes logical time, so the pause is *not* in the `Interval` and `Resumed` stays false; disabling a component lets logical time run, so the gap *is* in the `Interval` and `Resumed` is true.
- The real-clock loop now stays alive when nothing is scheduled (until stop) and is woken when something is scheduled, so a re-enabled component is picked up.

### Activation model: reacting, evolving with time, and the instant (verified against the code, 2026-11-14)

A flow has **one clock** per session (§ Session clock); it cannot be absent. What differs between nodes is *what wakes them*:

| kind | woken by | what it does | in the code |
|---|---|---|---|
| **event-driven** (script, connectors, debug, inject, catch...) | a message on an input port | processes it, possibly sends | bounded `Mailbox` + one sequential worker per node; `OnMessageAsync` |
| **time-driven** (`pid`, `first-order`, `script-step`) | the clock reaching an instant it asked for (period, `NextIn`, first activation) | freeze, compute, update, send (§ above); runs **whether or not anything arrived** | `IStepComponent`, input latches, `_schedule` priority queue |

- **The wire holds nothing.** A node is a generic slot: an input mailbox, an output side, and a plugin with the logic (no plugin: it forwards). `Send(port)` looks up the edges leaving that output (`_routes`), clones the message once per edge and puts it in the **mailbox of the target node, already addressed to the target input port** (`FlowRuntime.SendAsync`). Outputs have no queue of their own; the queues are the input mailboxes.
- **Nobody polls.** A message is delivered when it is sent; the clock wakes only the nodes that scheduled an instant. Observable behaviour equals "at every tick, look for messages", without a tick resolution and without idle CPU. When nothing is scheduled and no mailbox holds a message, the real-time loop sleeps until something is scheduled (`Wake`).
- **An instant, in simulation**: `AdvanceAsync` takes the next scheduled instant, runs the due step components (freeze/compute/update/send), then `DrainAsync`: a counter of messages accepted but not yet handled (`AddPending`/`CompletePending`) must reach zero before the next instant. So all event-driven consequences of an instant (including chains of nodes) finish before time moves on. Different nodes work in parallel inside that wait; each node is sequential. The *result* is independent of speed; the interleaving of independent nodes (for example the order of two debug traces in the same instant) is not specified.
- **Event and time together**: a time-driven node receives messages on its data inputs as **latched inputs** (the last per port); it does not react to them. They are read at its next activation (after the freeze). To make a time-driven node react to a message, wire an output to its **time port** (next subsection). A node that both reacts to a message on a data port *and* has its own period is not available yet.
- **Zero-delay loops**: between event-driven nodes they are bounded by the hop limit (`MAX_HOPS`) and by cycle back-pressure on cyclic edges; between time-driven nodes they cannot form (one-step delay, above).

### The time port (implemented)

Every time-driven node (`pid`, `first-order`, `script-step`) has a reserved input called **`time`**. It is never declared in `inputs` (the name is reserved) and, left alone, it is connected to the session clock: the node follows its period / `NextIn` as described above. In the editor it is drawn as a diamond at the top and at the bottom centre of the node (two handles, one port).

- **Wiring it**: an edge may target it, e.g. `to: { node: ctl, port: time }`, from any output. Several outputs may target the same time port, and one output may have edges to several time ports (a multicast / publish, as for any output).
- **Meaning**: a message arriving on the time port **activates the node at the current logical instant** (it is scheduled like a clock instant, so freeze/compute/update/send apply unchanged). The activation carries the message as `StepInput.Trigger`; several messages at the same instant give one activation with the latest as `Trigger`. `TimeEvent.Interval` is the logical time since the previous activation.
- **Wired replaces clock**: a node with at least one edge on its time port is *trigger-driven*: its period, its first activation and its own `NextIn` requests are ignored. (Not additive. Say so if you want both.)
- **Only time-driven nodes**: an edge on the time port of any other node (script, connector, debug...) is refused when the flow starts (`TIME_PORT`); those nodes already react to every message. The loader accepts the edge syntactically, as it does not know which types are time-driven.
- **Zero-delay loops**: trigger edges can form a cycle with no delay. At one logical instant the runtime allows at most 1000 activation rounds; beyond that the instant is cut, the nodes involved report status `ZERO_DELAY_LOOP`, and the session keeps running.
- **Model**: this is the "one event" idea: a message always goes to a queue and something (the clock, or another node's output) decides when a node runs. A *time message* is just a message delivered to the time port, produced either by the clock (unwired) or by an edge (wired).
### State persistence (design, not implemented)

What exists: the state of a time-driven component is JSON owned by the execution (`step.State`), and the logical time and the schedule are in the runtime. What does **not** exist: saving the mailboxes, loading anything, and the next wake-up instant is private (`TryPeekNext`).

Proposal, to be agreed before coding:
1. An optional interface for nodes (`SaveState` returning JSON, `LoadState`), for event-driven nodes that keep state (scripts with workspace, counters...). Edges have no state and need nothing.
2. A **session snapshot** taken at quiescence (between instants, after `DrainAsync`): logical time, scheduled instants, per-node state and latches, **the contents of the input mailboxes** (messages are JSON/text/binary payloads plus properties, so they are serialisable), session state. At quiescence the mailboxes are normally empty, which keeps the snapshot small and consistent.
3. Expose the **next due instant** (and "nothing is due") so that a host can save, stop the process and be woken by an external timer or event; on wake it loads the snapshot, processes the instant and saves again. `TimeEvent.Resumed` already tells a component that a gap happened.
4. Limits to state in advance: connectors (open sockets, MQTT sessions) are not part of a snapshot and are re-created; `inject.intervalMs` and connector timers use the machine clock, so they do not sleep with the session (§ Still open).
### Still open

- Subgraph participation changed at runtime (only components can be toggled at runtime; subgraphs are set in the YAML, flow or session).
- A recovery policy for disabled periods (replaying missed activations) and per-component choice of "keep grid" versus "restart period at re-enable". Only the no-recovery, grid-keeping policy exists.
- Disabling event-driven nodes (scripts, connectors) and `inject.intervalMs`, which still uses the machine timer.
- Structured/matrix script-step values, script-controlled NextIn and enforceable workspace reset remain open. Numeric periodic script steps are implemented in §6.
- Edges with time behaviour (delay, buffer). Nodes that react to a data message *and* run on their own period (a common event type); event-driven nodes with a time port; messages with a delivery delay.
- `inject.intervalMs` still uses the machine clock (`Task.Delay`), so it does not follow the simulated clock; `inject.once` now fires during start, before the first instant.
- Continuous-time simulation (numerical integration beyond explicit Euler in a single component, coordinated evaluation) is not addressed by the step mechanism.

## 5. Execution proxy (implemented)

Every event-driven node runs behind its own bounded mailbox and **one sequential worker**: a component never processes two events concurrently, independently of the host. Block or drop-oldest admission, cyclic back-pressure detection, catch routing and hop limits live in the runtime, not in plugins. Time-driven components are handled by the same runtime without a mailbox: input latches plus the instant scheduler, one step per component per instant.

## 6. Language engines

### Step 5: numeric script components (implemented, 2026-11-14)

`type: script-step` is an opt-in time-driven script, distinct from the unchanged event-driven `type: script`. Languages are exactly `pysharp`, `matsharp`, `qbsharp`. The loader requires `periodMs` (positive integer), literal nonempty `code`, a `state` mapping (empty allowed), and valid bindings. `state` may be flat or inside `settings`; output variables are declared by the output port list. Use named inputs such as `u`: the default `in` is reserved in the portable binding subset.

Input port names become variables (missing input = 0; finite numeric JSON or an object with numeric `value`). State keys declare persistent state variables. Names must be unique across inputs, outputs and state, case-insensitively, and pass the shared portable identifier/reserved-word checks in `ScriptStepVariables`. `dt` is interval in seconds, `now` is logical seconds since the Unix epoch, and `resumed` is numeric 0/1. The same scalar representation works in all three languages.

`ScriptStepNodeFactory.Create` wires the three production CodeSharp adapters through the existing runtime node factory. Runtime has no interpreter or JupyterSharp dependency. Each component owns one independent language session. Every activation restores declared state from the frozen `StepInput`, binds frozen inputs and resets output variables to a non-finite sentinel. Missing output assignments fail rather than replaying earlier values. All state and outputs must be finite real scalars; the factory converts MATLAB scalar MValue objects and rejects text, matrices and non-real complex values. State and outputs are gathered before returning a StepResult; publication and routing remain entirely in the runtime's freeze-compute-update-send path.

Periodic activation, time inheritance and runtime participation overrides are shared with other IStepComponent implementations. Re-enable preserves state, observes latched inputs, uses the original grid and binds the gap-inclusive dt and resumed=1. Scripts currently cannot request NextIn or a period-free activation. The Host registers the factory (`validate` checks `script-step` nodes, `run` executes them); embedding callers opt into the factory themselves (USAGE.md).

Only declared JSON state is supported as persistent model state. CodeSharp has no workspace removal/reset API: undeclared variables and definitions are not removed or sandboxed. Scripts must not use them as persistent model state; snapshot portability or hostile-script enforcement is not certified. QBSharp local declarations persist in the language workspace; do not repeatedly redeclare a temporary with Dim each activation. The demonstration reuses its declared error binding.

`limits.maxSteps` is not enforced by this bridge. A timeout token is used only for a language advertising Cancellation (QBSharp). PySharp/MatSharp cannot interrupt a running script: timeoutMs does not bound execution or disposal. `SupportsInterruption` and the factory's `Capabilities(language)` expose this distinction.

Verification: full Debug/Release suites each pass 510 tests with the one known Windows HTTPS skip, zero failures and zero build warnings/errors. Real YAML-loaded Python/MATLAB/QBSharp PID/plant loops (kp=2, ki=1, kd=0, period=100 ms, tau=1 s) agree with native components for all 201 samples over 20 simulated seconds within absolute tolerance 1e-10. Repeated and reversed node/edge declarations are exactly identical per language. Tests also cover production scalar conversion, two manager sessions with separate state/clocks, paused-session isolation, flow-level time inheritance, disable/re-enable with latched inputs and real-clock scheduled-grid progress with nonzero calculations. Real-clock tests are progress/grid tests, not latency or deadline guarantees. The earlier state-restoration mutation was detected by two tests and restored.

- **Implemented.** Script nodes run through `IScriptEngine`; only **QBSharp** is wired (`FlowSharp.Scripting.QBSharp`, native bindings: `msg`, `Send`, `Context`, `Param`, `Bytes`, `Json`).
- **Implemented for numeric step scripts.** PySharp, MatSharp and QBSharp use their CodeSharp adapters through the optional factory described above. No host callbacks are assumed. PySharp/MatSharp cancellation remains unsupported and visible in capabilities; event-driven PySharp/MatSharp scripts are not implemented.
- The JupyterSharp kernels are not a dependency of the runtime; engine reuse does not share sessions or variables.

## 7. Not yet in scope

Visual editor (planned in ANALYSIS.md §9), fluent .NET API, language server, control/simulation component libraries, a FlowSharp Jupyter kernel.
