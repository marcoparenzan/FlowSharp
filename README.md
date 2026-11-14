<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="branding/logo-dark.svg">
    <img alt="FlowSharp" src="branding/logo.svg" height="72">
  </picture>
</p>

# FlowSharp

A .NET 11 headless YAML flow engine with an embedded QBSharp interpreter. Gate 1 provides the loader, core/runtime, script bindings, optional context persistence and common nodes. A Blazor editor is planned. MQTT configuration, shared connection lifecycle, mqtt-out and mqtt-in have been verified with doubles through task 2.4. Real broker behavior and task 2.5 recovery/backpressure closure remain later tasks. MIT — Copyright (c) 2026 Marco Parenzan.

## Install and run

See [USAGE.md](USAGE.md), which starts with installation and prerequisites. From this folder:

```powershell
dotnet restore src/FlowSharp.slnx --configfile ops/NuGet.Config
dotnet build src/FlowSharp.slnx -c Release
dotnet test src/FlowSharp.slnx -c Release --filter "FullyQualifiedName~FlowSharp.Tests|FullyQualifiedName~FlowSharp.Spike.Tests|FullyQualifiedName~ConfigurationTests|FullyQualifiedName~MqttConnectionLifecycleTests|FullyQualifiedName~MqttOutputTests|FullyQualifiedName~MqttInputTests|FullyQualifiedName~MqttTopicMatcherTests" --logger "console;verbosity=minimal"
dotnet run --project src/FlowSharp.Host/FlowSharp.Host.csproj -c Release --no-build --no-restore -- demo
```

The demo reads `D:\Configurations\FlowSharp\projects\demo-plant\flow.yaml` and its include, uses explicit placeholder credentials/mocked MQTT/OPC UA nodes, and asserts synthetic JSON/binary delivery. It opens no brokers. Only `demo` has those providers; normal `validate`/`run` fail on unresolved credentials. `FLOWSHARP_CONFIG` overrides the configuration root.

Build outputs, test fixtures, TRX and uniquely named measurement reports are under `D:\Dev\BuildArtifacts\FlowSharp`; source is under src and operational configuration under ops. The real QBSharp.Core 0.7.0-alpha.4 net10 package is referenced unchanged from the local feed; FlowSharp itself is net11-only.

Use Has/Get/Set for JSON/object keys. See [ARCHITECTURE.md](ARCHITECTURE.md) for complete Payload conversion and include/sub-flow semantics. **YAML comments do not survive writer graph rewrites; every successful flow save creates a prior-byte backup.** Persistence requires explicit opt-in and one owner per state file.

[ROADMAP.md](ROADMAP.md) distinguishes implemented gates from future connectors/editor. [OPENPOINTS.md](OPENPOINTS.md) records actual evidence, known limits and untested behavior. Staged MQTT tasks through 2.4 are verified offline (270 selected tests). Task 2.5 and real broker verification are next; later MQTT tasks and OPC UA are not accepted merely because files exist. See ROADMAP for the stop-at-each-task plan. No publishing, global installation, commit or push is part of this work.
