<#
.SYNOPSIS
    Idempotent portable toolchain installer for ecom-rt (no admin rights required).
.DESCRIPTION
    Purpose: Downloads (or reuses from .downloads/) and extracts uv, JDK 21, Kafka, NiFi,
             and MySQL into .tools/, creates Python 3.11 .venv, installs pip packages,
             and creates .env from .env.example if missing.
    Inputs:  config/versions.psd1, producer/requirements.txt, .env.example
    Outputs: .tools/, .downloads/, .venv/, .env
#>

$ErrorActionPreference = "Stop"

$RepoRoot     = Split-Path -Parent $PSScriptRoot
$VersionsFile = Join-Path $RepoRoot "config\versions.psd1"
$Versions     = Import-PowerShellDataFile -Path $VersionsFile

$ToolsDir     = Join-Path $RepoRoot ".tools"
$DownloadsDir = Join-Path $RepoRoot ".downloads"

New-Item -ItemType Directory -Force -Path $ToolsDir     | Out-Null
New-Item -ItemType Directory -Force -Path $DownloadsDir | Out-Null

function Get-CachedFile {
    param(
        [string]$Url,
        [string]$FileName
    )
    $dest = Join-Path $DownloadsDir $FileName
    if (Test-Path $dest) {
        Write-Host "[cache] Using existing $FileName"
        return $dest
    }
    Write-Host "[download] Fetching $FileName from $Url ..."
    # Use curl.exe (built into Windows 10+) for reliable progress and redirect handling
    & curl.exe -L --fail --retry 3 -o $dest $Url
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to download $Url. You can download it manually to $dest and re-run setup.ps1."
    }
    return $dest
}

function Install-ZipTool {
    param(
        [string]$Name,
        [string]$Url,
        [string]$ArchiveName,
        [string]$TargetSubDir
    )
    $targetDir = Join-Path $ToolsDir $TargetSubDir
    if ((Test-Path $targetDir) -and (Get-ChildItem -Path $targetDir | Measure-Object).Count -gt 0) {
        Write-Host "[skip] $Name already installed in $targetDir"
        return
    }
    $archive = Get-CachedFile -Url $Url -FileName $ArchiveName
    New-Item -ItemType Directory -Force -Path $targetDir | Out-Null
    Write-Host "[extract] Extracting $ArchiveName to $targetDir ..."
    Expand-Archive -Path $archive -DestinationPath $targetDir -Force
}

function Install-TgzTool {
    param(
        [string]$Name,
        [string]$Url,
        [string]$ArchiveName,
        [string]$TargetSubDir
    )
    $targetDir = Join-Path $ToolsDir $TargetSubDir
    if ((Test-Path $targetDir) -and (Get-ChildItem -Path $targetDir | Measure-Object).Count -gt 0) {
        Write-Host "[skip] $Name already installed in $targetDir"
        return
    }
    $archive = Get-CachedFile -Url $Url -FileName $ArchiveName
    New-Item -ItemType Directory -Force -Path $targetDir | Out-Null
    Write-Host "[extract] Extracting $ArchiveName to $targetDir ..."
    # Windows 10+ includes tar.exe which handles .tgz natively
    & tar.exe -xzf $archive -C $targetDir
    if ($LASTEXITCODE -ne 0) {
        throw "tar.exe failed extracting $archive"
    }
}

# 1. Portable uv
Install-ZipTool -Name "uv" -Url $Versions.UvUrl -ArchiveName "uv-windows.zip" -TargetSubDir "uv"

# 2. Portable JDK 21 (Temurin)
Install-ZipTool -Name "JDK 21" -Url $Versions.JavaUrl -ArchiveName "temurin-jdk21.zip" -TargetSubDir "jdk"

# 3. Portable Kafka (KRaft)
$kafkaArchive = "kafka_$($Versions.KafkaScalaVersion)-$($Versions.KafkaVersion).tgz"
Install-TgzTool -Name "Kafka $($Versions.KafkaVersion)" -Url $Versions.KafkaUrl -ArchiveName $kafkaArchive -TargetSubDir "kafka"

# 4. Portable NiFi
$nifiArchive = "nifi-$($Versions.NiFiVersion)-bin.zip"
Install-ZipTool -Name "NiFi $($Versions.NiFiVersion)" -Url $Versions.NiFiUrl -ArchiveName $nifiArchive -TargetSubDir "nifi"

# 5. Portable MySQL
$mysqlArchive = "mysql-$($Versions.MySqlVersion)-winx64.zip"
Install-ZipTool -Name "MySQL $($Versions.MySqlVersion)" -Url $Versions.MySqlUrl -ArchiveName $mysqlArchive -TargetSubDir "mysql"

# Load env.ps1 so uv and java are on PATH for this process
. (Join-Path $PSScriptRoot "env.ps1")

# 6. Python 3.11 + .venv + dependencies via uv
$uvExe = Join-Path $ToolsDir "uv\uv.exe"
$venvDir = Join-Path $RepoRoot ".venv"

Write-Host "[python] Ensuring Python $($Versions.PythonVersion) via uv..."
& $uvExe python install $Versions.PythonVersion
if ($LASTEXITCODE -ne 0) { throw "uv python install failed" }

if (-not (Test-Path $venvDir)) {
    Write-Host "[venv] Creating .venv with Python $($Versions.PythonVersion)..."
    & $uvExe venv $venvDir --python $Versions.PythonVersion
    if ($LASTEXITCODE -ne 0) { throw "uv venv creation failed" }
} else {
    Write-Host "[skip] .venv already exists"
}

$reqFile = Join-Path $RepoRoot "producer\requirements.txt"
Write-Host "[pip] Installing Python packages from producer/requirements.txt..."
& $uvExe pip install --python (Join-Path $venvDir "Scripts\python.exe") -r $reqFile
if ($LASTEXITCODE -ne 0) { throw "uv pip install failed" }

# 7. Create .env from .env.example if missing
$envFile = Join-Path $RepoRoot ".env"
$envExample = Join-Path $RepoRoot ".env.example"
if (-not (Test-Path $envFile)) {
    Copy-Item -Path $envExample -Destination $envFile
    Write-Host "[env] Created .env from .env.example — please edit passwords in .env before starting services."
} else {
    Write-Host "[skip] .env already exists"
}

Write-Host "`nSetup complete! Run '. .\scripts\env.ps1' to load tool paths in your shell."
