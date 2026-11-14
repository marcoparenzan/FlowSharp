<#
.SYNOPSIS  Rebuilds wwwroot/css/app.css from Styles/app.css with Tailwind CSS v4.
.DESCRIPTION
    Tailwind is installed once under D:\Dev\BuildArtifacts\tools\tailwind (npm i tailwindcss @tailwindcss/cli), outside the repository.
    The input is copied there so that 'tailwindcss' resolves; @source is made absolute. The generated wwwroot/css/app.css is committed,
    so building the web application needs neither node nor Tailwind.
#>
param([switch]$Watch)
$ErrorActionPreference = 'Stop'
$tools = 'D:\Dev\BuildArtifacts\tools\tailwind'
$cli = Join-Path $tools 'node_modules\@tailwindcss\cli\dist\index.mjs'
if (-not (Test-Path $cli)) { throw "Tailwind is not installed: cd $tools; npm i tailwindcss @tailwindcss/cli" }
$components = ((Join-Path $PSScriptRoot 'Components') -replace '\\', '/')
(Get-Content "$PSScriptRoot\Styles\app.css" -Raw).Replace('@source "../Components"', "@source `"$components`"") | Set-Content (Join-Path $tools 'input.css') -Encoding utf8NoBOM
$a = @($cli, '-i', (Join-Path $tools 'input.css'), '-o', "$PSScriptRoot\wwwroot\css\app.css", '--minify')
if ($Watch) { $a += '--watch' }
node @a
