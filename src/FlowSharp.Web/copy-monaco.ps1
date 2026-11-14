<#
.SYNOPSIS  Copies the part of Monaco Editor the web editor uses into wwwroot/lib/monaco/vs (committed, so no node is needed to build).
.DESCRIPTION
    Monaco is installed once outside the repository: cd D:\Dev\BuildArtifacts\tools\monaco; npm i monaco-editor@0.52.2
    Only the editor core, the loader, the worker, the icon font and the languages used for scripts (VB for QBSharp, Python, C#, PowerShell) are copied.
#>
$ErrorActionPreference = 'Stop'
$src = 'D:\Dev\BuildArtifacts\tools\monaco\node_modules\monaco-editor\min\vs'
if (-not (Test-Path $src)) { throw "Monaco is not installed: cd D:\Dev\BuildArtifacts\tools\monaco; npm i monaco-editor@0.52.2" }
$dst = Join-Path $PSScriptRoot 'wwwroot\lib\monaco\vs'
if (Test-Path $dst) { Remove-Item $dst -Recurse -Force }
$files = @('loader.js', 'editor\editor.main.js', 'editor\editor.main.css', 'base\worker\workerMain.js', 'base\browser\ui\codicons\codicon\codicon.ttf') +
         (('vb', 'python', 'csharp', 'powershell') | ForEach-Object { "basic-languages\$_\$_.js" })
foreach ($f in $files) { $to = Join-Path $dst $f; New-Item -ItemType Directory -Force (Split-Path $to) | Out-Null; Copy-Item (Join-Path $src $f) $to }
Copy-Item (Join-Path $src '..\..\LICENSE') (Join-Path $dst '..\LICENSE.txt') -ErrorAction SilentlyContinue
Copy-Item (Join-Path $src '..\..\ThirdPartyNotices.txt') (Join-Path $dst '..\ThirdPartyNotices.txt') -ErrorAction SilentlyContinue
'{0:N1} MB copied' -f ((Get-ChildItem $dst -Recurse -File | Measure-Object Length -Sum).Sum / 1MB)
