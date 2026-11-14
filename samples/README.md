# FlowSharp samples

Six small flows that run with no broker, no server and no credentials. Each one is a normal FlowSharp program (schema 2) with comments that explain what it shows; they are also exercised by `src/FlowSharp.Tests/SamplesTests.cs`, so they cannot silently stop working.

| Sample | What it shows |
|---|---|
| [hello](projects/hello/flow.yaml) | The smallest flow: `inject` → QBSharp `script` → `debug`. Explicit edges. |
| [ports](projects/ports/flow.yaml) | Named output ports (`hot`, `cold`) and named input ports (`a`, `b`); no implicit matching. |
| [errors](projects/errors/flow.yaml) | A script fails on bad input; the `catch` node receives the message and the flow keeps going. |
| [pid-loop](projects/pid-loop/flow.yaml) | Time as an event: PID controller and first-order plant in a closed loop on a simulated clock. |
| [time-participation](projects/time-participation/flow.yaml) | One group included twice, one copy with `time: disable`; re-enabling it at run time. |
| [script-loop](projects/script-loop/flow.yaml) | The pid-loop with scripts: a Python controller and a MATLAB plant (`script-step`), same numbers as the native components. |

## Running a sample

The runner executes a flow on a **simulated clock** and prints what its `debug` nodes receive (the real host never logs payloads; this tool does, for experiments). Installation and prerequisites are in [../USAGE.md](../USAGE.md); .NET 11 is all you need. From the repository root:

```powershell
dotnet run --project samples/Runner -c Release -- samples/projects/hello/flow.yaml
```

Options: `--seconds N` (simulated time, default 10), `--every N` (print one message in N per debug node), `--enable node@seconds` / `--disable node@seconds` (change a time-driven component's participation at a simulated instant; repeatable).

### hello

```
flow: hello   nodes: 3   edges: 2   simulated: 10 s

t=  0.000 s  result       [in] {"name":"FlowSharp","greeting":"Hello, FlowSharp!"}
```

### ports

```
t=  0.000 s  mix          [a] {"t":31.5,"class":"hot"}
t=  0.000 s  mix          [b] {"t":4,"class":"cold"}
```

`[a]` and `[b]` are the input ports on which `mix` received the messages.

### errors

```
t=  0.000 s  problems     [in] {"other":1}   [error from double: QBS2001]
t=  0.000 s  result       [in] {"value":21,"doubled":42}
```

The message without `value` reached `problems` with a sanitized error (node id and code), the other one was doubled. The runner also prints `node error status: double: QBS2001`; it is informational and does not make the run fail.

### pid-loop

```
dotnet run --project samples/Runner -c Release -- samples/projects/pid-loop/flow.yaml --seconds 20 --every 20
```

```
t=  0.000 s  scope        [in] 0
t=  2.000 s  scope        [in] 0.8653061770353885
t=  4.000 s  scope        [in] 0.9374161734001769
...
t= 20.000 s  scope        [in] 0.9998570476816633

201 logical instants; messages seen by debug nodes: scope=201
```

201 instants (one every 100 ms, 0 to 20 s inclusive). The output is the same on every run and on every machine, whatever the declaration order of nodes and edges: at each instant the runtime freezes inputs and state, computes all steps from the frozen values, publishes the new states, then sends the outputs.

### time-participation

```
dotnet run --project samples/Runner -c Release -- samples/projects/time-participation/flow.yaml --seconds 3 --every 5
```

```
t=  0.000 s  a/scope      [in] 0
t=  0.500 s  a/scope      [in] 0.34390000000000004
...
31 logical instants; messages seen by debug nodes: a/scope=31
```

Only group `a` produces output. Group `b` is disabled (`time: disable` on its include entry): it still receives the input and keeps its state, but its time activations are skipped. Now enable `b/plant` after one second:

```
dotnet run --project samples/Runner -c Release -- samples/projects/time-participation/flow.yaml --seconds 2 --enable b/plant@1
```

```
  (t=1 s: b/plant time participation -> Enable)
...
t=  1.100 s  a/scope      [in] 0.6513215599000001
t=  1.100 s  b/scope      [in] 0
t=  1.200 s  b/scope      [in] 0
t=  1.300 s  b/scope      [in] 0.1
...
21 logical instants; messages seen by debug nodes: a/scope=21, b/scope=10
```

`b` resumes on its original 100 ms grid at 1.1 s. Nothing is replayed for the first second. Because `b/plant` had never been activated, its first activation has no previous activation to measure from (interval zero), so it needs one more instant before the state starts moving: it is a second behind where `a` was at the same age, not caught up.

### script-loop

```
dotnet run --project samples/Runner -c Release -- samples/projects/script-loop/flow.yaml --seconds 20 --every 20
```

```
t=  0.000 s  scope        [in] 0
t=  2.000 s  scope        [in] 0.8653061770353885
...
t= 20.000 s  scope        [in] 0.9998570476816633

201 logical instants; messages seen by debug nodes: scope=201
```

The controller is a PySharp script and the plant a MatSharp script, in the same loop; the numbers are the ones of `pid-loop` (the tests check all 201 samples to 1e-10). A `script-step` node is time-driven: every `periodMs` the runtime freezes its inputs and declared `state`, binds them as variables (input port names, state names, `dt` and `now` in seconds, `resumed` 0/1), runs the script once, then reads back the declared state and the output ports. Limits: values are finite real scalars (no matrices or strings), activations are periodic, an output that the script does not assign is an error for that step, and PySharp and MatSharp cannot interrupt a script that never ends. See [../USAGE.md](../USAGE.md) and [../LANGUAGE.md](../LANGUAGE.md).

## Using the real host

The samples are laid out like a FlowSharp configuration (`projects/<name>/flow.yaml`), so the host can validate them with `samples` as the configuration root:

```powershell
$env:FLOWSHARP_CONFIG = "$PWD\samples"
dotnet run --project src/FlowSharp.Host -c Release -- validate hello/flow.yaml
```

`validate` loads the flow, checks the graph and compiles the scripts without opening any connection; it also accepts `script-loop`. `run` uses the real clock and, as designed, does not print payloads. `script-step` nodes work in the host too: `validate` creates each one to check its language, period, state and bindings (a wrong language or a missing `state` is rejected with file, line and column), and `run` executes them on the real clock. To *see* the values use the runner above.

## What is not here

- **Connectors** (MQTT, OPC UA, HTTP, Folder) need a broker, a server or configured roots and credentials, so there is no sample that you can run without setting something up. Their configuration is described in [../USAGE.md](../USAGE.md).
- **A host mode that prints payloads or runs on the simulated clock**: only the runner does that; the host never logs payloads.
- No visual editor yet: flows are written as YAML.

To convert a schema 1 flow to schema 2 use the host's `migrate` command (see USAGE).
