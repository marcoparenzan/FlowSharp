# FlowSharp — the language

FlowSharp is a graph programming language: stateful components, named ports, timestamped messages and time as an event. The YAML file and the (future) visual editor are two representations of the same program; the runtime executes the graph. This document records the semantics **as implemented**, the decisions taken, and what is still open. Connector details are in ARCHITECTURE.md.

Status legend: **implemented** (code + tests), **decided** (agreed, not yet built), **open** (to be decided).

## 1. Program, definition, execution

- **Implemented.** A program is a `FlowDefinition`: nodes, edges, connections, parameters. It is immutable. `FlowRuntime` executes one definition; each `FlowRuntime` instance is one independent execution (own mailboxes, context stores, workers).
- **Decided.** Separate a runtime that manages executions from the execution itself (`FlowExecutionSession`), with an explicit lifecycle (create, start, pause/resume, stop, complete, cancel, dispose). Program edits require a new session; no implicit hot update.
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

- **Implemented.** `FlowMessage` is the envelope: id, topic, payload (`JsonPayload`, `BinaryPayload`, `TextPayload`), properties, hop count, error, delivery port. JSON payloads are cloned per branch; binary memory is shared read-only.
- **Decided.** A common `FlowEvent` with `NotificationEvent` (data, commands, notifications) and `TimeEvent`. Every message carries a logical instant; the envelope also distinguishes physical receive time and physical processing time.

## 4. Time (decided, not implemented)

- Each node has one reserved time input, separate from data ports (edges: to evaluate). A session clock (real or simulated, built on .NET `TimeProvider`) drives a time bus; components may request periodic or one-shot activations through the clock, never through their own timers. Adapters' real-time needs stay explicit and separate.
- **Semantics proposed by the author, pending confirmation of the wording:** at each logical instant a component reads its *current state* and the inputs of that instant, *computes the evolution*, then *updates the state*. Reads see values frozen at the instant, so the order of arrival within the same instant does not change the result (discrete-time `x(t+1) = f(x(t), u(t))`). The runtime will separate reading (frozen state/inputs) from writing (new state published at the end of the instant).
- To define before implementing: the interval carried by a `TimeEvent` for components activated at a rate different from the base clock; late external messages; the condition for the simulated clock to advance; messages produced during the current instant; zero-delay cycles (today guarded only by `MaxHops`).

## 5. Execution proxy (implemented, to be extended)

Every node runs behind its own bounded mailbox and **one sequential worker**: a component never processes two events concurrently, independently of the host. Block or drop-oldest admission, cyclic back-pressure detection, catch routing and hop limits live in the runtime, not in plugins. The time input and logical ordering will be added here.

## 6. Language engines

- **Implemented.** Script nodes run through `IScriptEngine`; only **QBSharp** is wired (`FlowSharp.Scripting.QBSharp`, native bindings: `msg`, `Send`, `Context`, `Param`, `Bytes`, `Json`).
- **Decided (scope now: PySharp, MatSharp, QBSharp).** PySharp and MatSharp through their CodeSharp adapters. The CodeSharp contract runs text and reads/writes variables, but has no host callback, and MatSharp variables accept only numbers, strings and matrices. The proposed common style is: inputs set as variables, script computes, the adapter reads the declared output variables and sends them. PySharp and MatSharp cannot interrupt a running script, so `limits.timeoutMs` cannot stop them; this must be visible in capabilities.
- The JupyterSharp kernels are not a dependency of the runtime; engine reuse does not share sessions or variables.

## 7. Not yet in scope

Visual editor (planned in ANALYSIS.md §9), fluent .NET API, language server, control/simulation component libraries, a FlowSharp Jupyter kernel.
