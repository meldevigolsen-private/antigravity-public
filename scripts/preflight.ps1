<#
.SYNOPSIS
  Run environment, 64-bit ODBC, DLL, proxy, TLS CA, Netezza, and Azure diagnostics.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$Root,
    [string]$ReleaseDir,
    [ValidateSet("dev", "test", "prod")]
    [string]$Env = "prod",
    [switch]$SkipNetwork
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

if (-not $ReleaseDir) {
    $ReleaseDir = Join-Path $Root "current"
}
$PythonExe = Join-Path $ReleaseDir "python\python.exe"
if (-not (Test-Path $PythonExe)) {
    throw "Portable python.exe not found at $PythonExe"
}

$EnvFile = Join-Path $Root "config\$Env.env"
$SettingsFile = Join-Path $Root "config\settings.yaml"
$env:PYTHONNOUSERSITE = "1"
$env:PYTHONDONTWRITEBYTECODE = "1"

$ArgsList = @("-m", "netezza_dq.cli", "preflight", "--env", $Env)
if (Test-Path $EnvFile) { $ArgsList += @("--env-file", $EnvFile) }
if (Test-Path $SettingsFile) { $ArgsList += @("--settings", $SettingsFile) }
if ($SkipNetwork) { $ArgsList += "--skip-network" }

& $PythonExe @ArgsList
exit $LASTEXITCODE
