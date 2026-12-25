<#
.SYNOPSIS
  Build a relocatable, self-contained Windows x64 bundle using portable Python 3.12 (no venv).
.DESCRIPTION
  Run on the Windows 11 test laptop (which has internet, GitHub, and uv).
  Produces dist\netezza-dq-<version>.zip and dist\netezza-dq-<version>.zip.sha256
  ready to copy to the network share.
#>
[CmdletBinding()]
param(
    [string]$PythonVersion = "3.12",
    [string]$OutDir = "dist"
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location $RepoRoot

if (-not (Get-Command uv -ErrorAction SilentlyContinue)) {
    throw "uv is required on the build laptop. Install from https://docs.astral.sh/uv/"
}

$InitPy = Get-Content (Join-Path $RepoRoot "src\netezza_dq\__init__.py") -Raw
if ($InitPy -match '__version__\s*=\s*"([^"]+)"') {
    $Version = $Matches[1]
} else {
    throw "Could not parse __version__ from src\netezza_dq\__init__.py"
}

Write-Host "Building netezza-dq bundle v$Version (Python $PythonVersion x64)..." -ForegroundColor Cyan

$BuildRoot = Join-Path $RepoRoot "build"
$PyCacheDir = Join-Path $BuildRoot "_python_cache"
$StageDir = Join-Path $BuildRoot "netezza-dq-$Version"
$DistDir = Join-Path $RepoRoot $OutDir

if (Test-Path $StageDir) { Remove-Item $StageDir -Recurse -Force }
New-Item -ItemType Directory -Path $StageDir, $PyCacheDir, $DistDir -Force | Out-Null

# 1. Install Astral python-build-standalone CPython 3.12 x64 (no registry edits, no admin).
uv python install $PythonVersion --install-dir $PyCacheDir
$InstalledPy = Get-ChildItem -Path $PyCacheDir -Filter "python.exe" -Recurse |
    Where-Object { $_.DirectoryName -notmatch "\\venv\\|\\Scripts\\" } |
    Select-Object -First 1
if (-not $InstalledPy) {
    throw "Could not locate standalone python.exe under $PyCacheDir"
}

$TargetPyDir = Join-Path $StageDir "python"
Copy-Item -Path $InstalledPy.DirectoryName -Destination $TargetPyDir -Recurse -Force
$StagePythonExe = Join-Path $TargetPyDir "python.exe"

# 2. Export locked production dependencies (excluding dev extras like duckdb/pytest/ruff/webserver).
$ReqFile = Join-Path $BuildRoot "requirements-prod-lock.txt"
uv export --frozen --no-dev --no-editable --no-emit-project --output-file $ReqFile

# 3. Install dependencies directly into the portable Python (NO venv, NO pyvenv.cfg, NO .exe shims).
$env:PYTHONNOUSERSITE = "1"
uv pip install --python $StagePythonExe --no-compile --requirement $ReqFile

# 4. Build and install our package wheel with --no-deps.
$WheelDir = Join-Path $BuildRoot "wheel"
if (Test-Path $WheelDir) { Remove-Item $WheelDir -Recurse -Force }
uv build --wheel --out-dir $WheelDir
$AppWheel = Get-ChildItem -Path $WheelDir -Filter "netezza_dq-*.whl" | Select-Object -First 1
if (-not $AppWheel) {
    throw "Failed to build netezza_dq wheel."
}
uv pip install --python $StagePythonExe --no-deps --no-compile $AppWheel.FullName

# 5. Copy templates, scripts, and version marker.
Copy-Item -Path (Join-Path $RepoRoot "config") -Destination (Join-Path $StageDir "config") -Recurse -Force
Copy-Item -Path (Join-Path $RepoRoot "scripts") -Destination (Join-Path $StageDir "scripts") -Recurse -Force
Set-Content -Path (Join-Path $StageDir "VERSION") -Value $Version -Encoding ASCII

# Remove any local secrets accidentally sitting in config\
Get-ChildItem (Join-Path $StageDir "config") -Filter "*.env" | Remove-Item -Force -ErrorAction SilentlyContinue
$LocalCfg = Join-Path $StageDir "config\local"
if (Test-Path $LocalCfg) { Remove-Item $LocalCfg -Recurse -Force }

# 6. Relocatability self-test: copy to a completely different temp directory and verify imports.
$RelocTestDir = Join-Path ([System.IO.Path]::GetTempPath()) ("nz_dq_reloc_" + [guid]::NewGuid().ToString("N").Substring(0, 8))
try {
    Copy-Item -Path $StageDir -Destination $RelocTestDir -Recurse -Force
    $RelocPy = Join-Path $RelocTestDir "python\python.exe"
    Write-Host "Running relocatability self-test at $RelocTestDir..." -ForegroundColor Cyan
    & $RelocPy -I -m netezza_dq.cli --help | Out-Null
    & $RelocPy -I -c "import dagster, pyarrow, pyodbc, azure.storage.blob, pydantic, yaml; print('imports OK')"
    if ($LASTEXITCODE -ne 0) {
        throw "Relocatability import check failed!"
    }
} finally {
    if (Test-Path $RelocTestDir) { Remove-Item $RelocTestDir -Recurse -Force }
}

# 7. Archive bundle + SHA-256 checksum.
$ZipPath = Join-Path $DistDir "netezza-dq-$Version.zip"
$HashPath = "$ZipPath.sha256"
if (Test-Path $ZipPath) { Remove-Item $ZipPath -Force }
Compress-Archive -Path (Join-Path $StageDir "*") -DestinationPath $ZipPath -CompressionLevel Optimal
$Hash = (Get-FileHash -Path $ZipPath -Algorithm SHA256).Hash.ToLowerInvariant()
Set-Content -Path $HashPath -Value "$Hash  netezza-dq-$Version.zip" -Encoding ASCII

Write-Host "Bundle ready:" -ForegroundColor Green
Write-Host "  $ZipPath"
Write-Host "  $HashPath"
Write-Host "Copy both files to your network share releases folder, then run deploy.ps1 on the server."
