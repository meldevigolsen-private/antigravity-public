<#
.SYNOPSIS
  Register a non-admin user-level Windows Scheduled Task to run netezza-dq daily.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$Root,
    [string]$TaskName = "NetezzaDQ-Daily",
    [string]$AtTime = "05:30"
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

$RunScript = Join-Path $Root "current\scripts\run.ps1"
if (-not (Test-Path $RunScript)) {
    throw "run.ps1 not found at $RunScript. Run deploy.ps1 first."
}

$Action = New-ScheduledTaskAction `
    -Execute "powershell.exe" `
    -Argument "-NoProfile -ExecutionPolicy Bypass -File `"$RunScript`" -Root `"$Root`" -Env prod"

$Trigger = New-ScheduledTaskTrigger -Daily -At $AtTime
$Settings = New-ScheduledTaskSettingsSet `
    -StartWhenAvailable `
    -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2) `
    -MultipleInstances IgnoreNew

Register-ScheduledTask `
    -TaskName $TaskName `
    -Action $Action `
    -Trigger $Trigger `
    -Settings $Settings `
    -Description "Self-contained Dagster Netezza data quality profiling into Azure Blob Parquet." `
    -Force | Out-Null

Write-Host "Registered Scheduled Task '$TaskName' running daily at $AtTime." -ForegroundColor Green
Write-Host "Trigger a test run with: Start-ScheduledTask -TaskName '$TaskName'"
