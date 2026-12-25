<#
.SYNOPSIS
  Task Scheduler entrypoint: discover -> run -> prune DAGSTER_HOME -> rotate logs.
.DESCRIPTION
  Exit codes returned to Windows Task Scheduler:
    0 = All profiled views succeeded and all error-severity DQ checks passed
    2 = One or more view queries failed/timed out OR error-severity DQ checks failed
    1 = Fatal crash (config, discovery, or Azure upload failure)
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$Root,
    [ValidateSet("dev", "test", "prod")]
    [string]$Env = "prod",
    [string]$Schemas,
    [string]$Views,
    [switch]$DryRun,
    [switch]$SkipDiscover
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

$CurrentDir = Join-Path $Root "current"
$PythonExe = Join-Path $CurrentDir "python\python.exe"
$ConfigDir = Join-Path $Root "config"
$StateDir = Join-Path $Root "state"
$LogDir = Join-Path $StateDir "logs"
$DagsterHome = Join-Path $StateDir "dagster_home"
$ManifestPath = Join-Path $StateDir "discovered_views.json"

New-Item -ItemType Directory -Path $LogDir, $DagsterHome -Force | Out-Null

$Stamp = (Get-Date).ToUniversalTime().ToString("yyyyMMdd_HHmmss")
$LogFile = Join-Path $LogDir "netezza_dq_${Env}_${Stamp}.log"

$EnvFile = Join-Path $ConfigDir "$Env.env"
$SettingsFile = Join-Path $ConfigDir "settings.yaml"
$RulesFile = Join-Path $ConfigDir "rules.yaml"

$env:PYTHONNOUSERSITE = "1"
$env:PYTHONDONTWRITEBYTECODE = "1"
$env:DAGSTER_HOME = $DagsterHome

if (-not (Test-Path $PythonExe)) {
    "FATAL: Portable python.exe not found at $PythonExe" | Tee-Object -FilePath $LogFile -Append
    exit 1
}

function Invoke-Cli([string[]]$CliArgs) {
    & $PythonExe -m netezza_dq.cli @CliArgs 2>&1 | Tee-Object -FilePath $LogFile -Append
    return $LASTEXITCODE
}

$CommonArgs = @("--env", $Env, "--manifest", $ManifestPath)
if (Test-Path $EnvFile) { $CommonArgs += @("--env-file", $EnvFile) }
if (Test-Path $SettingsFile) { $CommonArgs += @("--settings", $SettingsFile) }

if (-not $SkipDiscover) {
    $DiscArgs = @("discover") + $CommonArgs
    if ($Schemas) { $DiscArgs += @("--schemas", $Schemas) }
    if ($Views) { $DiscArgs += @("--views", $Views) }
    $DiscExit = Invoke-Cli $DiscArgs
    if ($DiscExit -ne 0) {
        "FATAL: discover step exited with code $DiscExit" | Tee-Object -FilePath $LogFile -Append
        exit 1
    }
}

$RunArgs = @("run") + $CommonArgs + @("--log-dir", $LogDir)
if (Test-Path $RulesFile) { $RunArgs += @("--rules", $RulesFile) }
if ($Schemas) { $RunArgs += @("--schemas", $Schemas) }
if ($Views) { $RunArgs += @("--views", $Views) }
if ($DryRun) { $RunArgs += "--dry-run" }

$RunExit = Invoke-Cli $RunArgs
"Run finished with exit code $RunExit (UTC $(Get-Date -Format 'o'))" | Tee-Object -FilePath $LogFile -Append
exit $RunExit
