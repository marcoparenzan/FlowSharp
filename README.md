<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="branding/logo-dark.svg">
    <img alt="FlowSharp" src="branding/logo.svg" height="72">
  </picture>
</p>

# FlowSharp

Scheduler rounds Step A is implemented on `agent/scheduler-rounds`: simulation only, Debug/Release 613 passed and browser e2e 16/16. Real scheduling and runtime snapshots remain unimplemented; see OPENPOINTS.md.

**Step 5 numeric script components implemented:** YAML `script-step` and the optional production factory support PySharp, MatSharp and QBSharp. Real PID loops agree with native components within 1e-10 and are deterministic under reversed declarations. Debug/Release each pass 510 tests with one known HTTPS skip. Runtime stays interpreter-independent; Host/CLI integration is not included. See LANGUAGE.md for scalar-only, cancellation and workspace-state limits.

A .NET 11 graph programming language and embeddable runtime: stateful components (nodes and edges) with named ports, persisted as YAML, with QBSharp script nodes and MQTT, OPC UA, HTTP and Folder connectors. Schema 2 (named ports, explicit edges) is the current format; schema 1 (`wires`) still runs and `migrate` converts it. The language semantics, decisions and open points are in [LANGUAGE.md](LANGUAGE.md). Time is an event: messages carry a logical instant, time-driven components (built-in `pid`, `first-order`) run on a real or deterministic simulated session clock, can be paused, and can opt in or out of time events per session, flow, include or component. A Blazor editor and PySharp/MatSharp engines are planned. MIT — Copyright (c) 2026 Marco Parenzan.

## Samples

Six small flows that run with no broker, no server and no credentials are in [samples/](samples/README.md): hello, named ports, error handling with `catch`, a PID loop on a simulated clock, time participation, and the same loop with a Python controller and a MATLAB plant. A runner executes them on a simulated clock and prints what the debug nodes receive; the tests keep them working.

## Visual editor

`FlowSharp.Web` is a Blazor visual editor with two modes: *Development* (open a project, edit the graph, run it) and *Embedded* (a fixed project running on a device, read-only dashboard, `/healthz`). See [USAGE.md](USAGE.md#visual-editor-and-dashboard-flowsharp-web).

## Install and run

See [USAGE.md](USAGE.md), which starts with installation and prerequisites. From this folder:

```powershell
dotnet restore src/FlowSharp.slnx --configfile ops/NuGet.Config
dotnet build src/FlowSharp.slnx -c Release
dotnet test src/FlowSharp.slnx -c Release --filter "FullyQualifiedName~FlowSharp.Tests|FullyQualifiedName~FlowSharp.Spike.Tests|FullyQualifiedName~ConfigurationTests|FullyQualifiedName~MqttConnectionLifecycleTests|FullyQualifiedName~MqttOutputTests|FullyQualifiedName~MqttInputTests|FullyQualifiedName~MqttTopicMatcherTests" --logger "console;verbosity=minimal"
dotnet run --project src/FlowSharp.Host/FlowSharp.Host.csproj -c Release --no-build --no-restore -- demo
```

The demo reads `D:\Configurations\FlowSharp\projects\demo-plant\flow.yaml` and its include, uses explicit placeholder credentials/mocked MQTT/OPC UA nodes, and asserts synthetic JSON/binary delivery. It opens no brokers. Only `demo` has those providers; normal `validate`/`run` fail on unresolved credentials. `FLOWSHARP_CONFIG` overrides the configuration root.

Build outputs, test fixtures, TRX and uniquely named measurement reports are under `D:\Dev\BuildArtifacts\FlowSharp`; source is under src and operational configuration under ops. QBSharp.Core 0.7.0-net11-preview.1 comes from the local feed; FlowSharp is net11-only.

Use Has/Get/Set for JSON/object keys. See [ARCHITECTURE.md](ARCHITECTURE.md) for complete Payload conversion and include/sub-flow semantics. **YAML comments do not survive writer graph rewrites; every successful flow save creates a prior-byte backup.** Persistence requires explicit opt-in and one owner per state file.

[ROADMAP.md](ROADMAP.md) distinguishes implemented gates from future connectors/editor. [OPENPOINTS.md](OPENPOINTS.md) records actual evidence, known limits and untested behavior. Staged MQTT tasks through 2.4 are verified offline (270 selected tests). Task 2.5 and real broker verification are next; later MQTT tasks and OPC UA are not accepted merely because files exist. See ROADMAP for the stop-at-each-task plan. Nothing is published to nuget.org; the repository is on GitHub (private).
