<#
.SYNOPSIS
    Runs the editor end-to-end check (editor.e2e.mjs) against a throwaway copy of a sample project.
.DESCRIPTION
    Starts FlowSharp.Web in Development mode on a free loopback port with a scratch configuration root (a copy of samples/projects/hello as
    project "demo"), drives Edge headless through it with node, and prints one PASS/FAIL line per step. Screenshots go to the shots folder.
    Nothing is installed; it needs a built FlowSharp.Web, node on PATH and Microsoft Edge (or Chrome). Output stays under D:\Dev\BuildArtifacts.
.EXAMPLE
    dotnet build src/FlowSharp.Web; pwsh src/FlowSharp.Web/js-tests/run-editor-e2e.ps1
#>
param(
    [string]$Browser = ('C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe', 'C:\Program Files\Microsoft\Edge\Application\msedge.exe', 'C:\Program Files\Google\Chrome\Application\chrome.exe' | Where-Object { Test-Path $_ } | Select-Object -First 1),
    [string]$Out = 'D:\Dev\BuildArtifacts\tmp\editor-e2e'
)
$ErrorActionPreference = 'Stop'
if (-not $Browser) { throw 'No Edge or Chrome found.' }
$repo = Resolve-Path (Join-Path $PSScriptRoot '..\..\..')
$webProject = Join-Path $repo 'src\FlowSharp.Web'
$dll = Get-ChildItem 'D:\Dev\BuildArtifacts\FlowSharp\FlowSharp.Web' -Recurse -Filter FlowSharp.Web.dll | Where-Object { $_.FullName -match '[\\/]bin[\\/]Debug[\\/]' -and (Test-Path (Join-Path $_.DirectoryName 'FlowSharp.Web.runtimeconfig.json')) } | Sort-Object LastWriteTime -Descending | Select-Object -First 1 -ExpandProperty FullName
if (-not $dll) { throw 'Build src/FlowSharp.Web first.' }
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$work = Join-Path $Out $stamp; $config = Join-Path $work 'config'; $shots = Join-Path $work 'shots'
New-Item -ItemType Directory -Force (Join-Path $config 'projects\demo'), $shots | Out-Null
Copy-Item (Join-Path $repo 'samples\projects\hello\flow.yaml') (Join-Path $config 'projects\demo\flow.yaml')
$port = Get-Random -Minimum 5300 -Maximum 5800
$log = Join-Path $work 'web.log'
$server = Start-Process dotnet -ArgumentList @($dll, '--urls', "http://localhost:$port", "--FlowSharp:Mode=Development", "--FlowSharp:ConfigRoot=$config") -WorkingDirectory $webProject -RedirectStandardOutput $log -RedirectStandardError (Join-Path $work 'web.err') -PassThru -NoNewWindow
try {
    for ($i = 0; $i -lt 60; $i++) { Start-Sleep -Milliseconds 250; if ((Get-Content $log -Raw -ErrorAction SilentlyContinue) -match 'Now listening') { break } }
    node (Join-Path $PSScriptRoot 'editor.e2e.mjs') --url "http://localhost:$port" --edge $Browser --config $config --project demo --shots $shots
    $code = $LASTEXITCODE
    Write-Host "`nscreenshots: $shots"
    exit $code
}
finally { if (-not $server.HasExited) { Stop-Process -Id $server.Id -Force } }
