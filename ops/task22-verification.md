# Task 2.2 verification commands

Run from the repository root. These filters deliberately exclude tests that open MQTT brokers or exercise later packet/node tasks.

```powershell
dotnet build src/FlowSharp.slnx -c Debug
dotnet test src/FlowSharp.slnx -c Debug --no-build --no-restore --filter "FullyQualifiedName~FlowSharp.Tests|FullyQualifiedName~FlowSharp.Spike.Tests|FullyQualifiedName~ConfigurationTests|FullyQualifiedName~MqttConnectionLifecycleTests" --logger "console;verbosity=minimal" --logger trx --results-directory D:\Dev\BuildArtifacts\FlowSharp\test-results\task22-debug-offline-final
dotnet build src/FlowSharp.slnx -c Release
dotnet test src/FlowSharp.slnx -c Release --no-build --no-restore --filter "FullyQualifiedName~FlowSharp.Tests|FullyQualifiedName~FlowSharp.Spike.Tests|FullyQualifiedName~ConfigurationTests|FullyQualifiedName~MqttConnectionLifecycleTests" --logger "console;verbosity=minimal" --logger trx --results-directory D:\Dev\BuildArtifacts\FlowSharp\test-results\task22-release-offline-final
```

For repeat runs choose a new results directory so prior evidence remains intact. Full Core/Spike regressions include real QBSharp soaks but no MQTT broker. Task 2.2 transport mocks are cooperative in-memory implementations, not MQTTnet clients. Keep the distinction between filtered-out tests and test-run skipped results.
