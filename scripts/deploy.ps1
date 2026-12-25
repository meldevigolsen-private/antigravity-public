<#
.SYNOPSIS
  Deploy or roll back a netezza-dq release on the Windows Server (no admin rights required).
.DESCRIPTION
  Copies the release zip from a network share into a local directory, verifies SHA-256,
  extracts into <Target>\releases\<version>\, runs preflight checks, and swaps the
  <Target>\current directory junction atomically. Persistent <Target>\config\ and
  <Target>\state\ are never overwritten.
#>
[CmdletBinding()]
param(
    [string]$Source,
    [Parameter(Mandatory = $true)]
    [string]$Target,
    [int]$KeepReleases = 3,
    [switch]$Rollback,
    [switch]$SkipPreflight
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

$ConfigDir = Join-Path $Target "config"
$StateDir = Join-Path $Target "state"
$ReleasesDir = Join-Path $Target "releases"
$CurrentLink = Join-Path $Target "current"

function Set-CurrentJunction([string]$DestinationPath) {
    if (Test-Path $CurrentLink) {
        $item = Get-Item $CurrentLink -Force
        if ($item.Attributes -band [System.IO.FileAttributes]::ReparsePoint) {
            cmd /c rmdir "$CurrentLink" | Out-Null
        } else {
            throw "$CurrentLink exists and is not a junction."
        }
    }
    New-Item -ItemType Junction -Path $CurrentLink -Target $DestinationPath | Out-Null
}

if ($Rollback) {
    $ActiveTarget = $null
    if (Test-Path $CurrentLink) {
        $ActiveTarget = (Get-Item $CurrentLink -Force).Target
    }
    $AllReleases = @(Get-ChildItem -Path $ReleasesDir -Directory | Sort-Object LastWriteTime -Descending)
    $Previous = $AllReleases | Where-Object { $_.FullName -ne $ActiveTarget } | Select-Object -First 1
    if (-not $Previous) {
        throw "No previous release found under $ReleasesDir to roll back to."
    }
    Write-Host "Rolling back current -> $($Previous.Name)..." -ForegroundColor Yellow
    Set-CurrentJunction $Previous.FullName
    Write-Host "Rollback complete. Active version: $($Previous.Name)" -ForegroundColor Green
    exit 0
}

if (-not $Source) {
    throw "-Source <path-to-zip> is required unless -Rollback is specified."
}
if (-not (Test-Path $Source)) {
    throw "Release zip not found: $Source"
}

New-Item -ItemType Directory -Path $ConfigDir, $StateDir, (Join-Path $StateDir "logs"), (Join-Path $StateDir "dagster_home"), $ReleasesDir -Force | Out-Null

# Verify SHA-256 checksum if sidecar file exists.
$HashFile = "$Source.sha256"
if (Test-Path $HashFile) {
    $Expected = ((Get-Content $HashFile -Raw).Trim() -split "\s+")[0].ToLowerInvariant()
    $Actual = (Get-FileHash -Path $Source -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($Expected -ne $Actual) {
        throw "SHA-256 mismatch for $Source! Expected $Expected, got $Actual"
    }
    Write-Host "SHA-256 verified ($Actual)." -ForegroundColor Green
} else {
    Write-Warning "No .sha256 sidecar found at $HashFile; skipping checksum check."
}

# Copy zip locally first before extracting (faster and avoids SMB hiccups).
$LocalZip = Join-Path $StateDir ("incoming_" + (Split-Path $Source -Leaf))
Copy-Item -Path $Source -Destination $LocalZip -Force

$TempExtract = Join-Path $ReleasesDir ("_tmp_" + [guid]::NewGuid().ToString("N").Substring(0, 8))
try {
    Expand-Archive -Path $LocalZip -DestinationPath $TempExtract -Force
    $VersionFile = Join-Path $TempExtract "VERSION"
    if (-not (Test-Path $VersionFile)) {
        throw "Archive missing VERSION file."
    }
    $Version = (Get-Content $VersionFile -Raw).Trim()
    $ReleaseDir = Join-Path $ReleasesDir $Version
    if (Test-Path $ReleaseDir) {
        $Stamp = (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
        $ReleaseDir = Join-Path $ReleasesDir "${Version}_$Stamp"
    }
    Move-Item -Path $TempExtract -Destination $ReleaseDir
} finally {
    Remove-Item $LocalZip -Force -ErrorAction SilentlyContinue
    if (Test-Path $TempExtract) { Remove-Item $TempExtract -Recurse -Force -ErrorAction SilentlyContinue }
}

# Seed example config templates only if persistent config files do not yet exist.
$CfgPairs = @(
    @{ Src = "settings.example.yaml"; Dst = "settings.yaml" },
    @{ Src = "rules.example.yaml";    Dst = "rules.yaml" },
    @{ Src = "prod.env.example";      Dst = "prod.env" }
)
foreach ($pair in $CfgPairs) {
    $DstPath = Join-Path $ConfigDir $pair.Dst
    $SrcPath = Join-Path $ReleaseDir ("config\" + $pair.Src)
    if ((-not (Test-Path $DstPath)) -and (Test-Path $SrcPath)) {
        Copy-Item -Path $SrcPath -Destination $DstPath
        Write-Host "Seeded starter config: $DstPath (edit before first prod run)" -ForegroundColor Yellow
    }
}

# Preflight check on the new release before flipping current junction.
if (-not $SkipPreflight) {
    $PreScript = Join-Path $ReleaseDir "scripts\preflight.ps1"
    Write-Host "Running preflight against $ReleaseDir..." -ForegroundColor Cyan
    & $PreScript -Root $Target -ReleaseDir $ReleaseDir -Env prod -SkipNetwork
    if ($LASTEXITCODE -ne 0) {
        throw "Preflight failed on $ReleaseDir! Active 'current' junction was NOT changed."
    }
}

Set-CurrentJunction $ReleaseDir
Write-Host "Deployed netezza-dq -> $ReleaseDir (active via $CurrentLink)" -ForegroundColor Green

# Prune old releases beyond KeepReleases (never delete the active one).
$ActivePath = (Get-Item $CurrentLink -Force).Target
$OldReleases = @(
    Get-ChildItem -Path $ReleasesDir -Directory |
    Sort-Object LastWriteTime -Descending |
    Where-Object { $_.FullName -ne $ActivePath } |
    Select-Object -Skip ([Math]::Max($KeepReleases - 1, 0))
)
foreach ($old in $OldReleases) {
    Write-Host "Removing old release: $($old.Name)"
    Remove-Item -Path $old.FullName -Recurse -Force -ErrorAction SilentlyContinue
}
