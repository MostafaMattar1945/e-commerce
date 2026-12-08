<#
.SYNOPSIS
    Sets process-scoped environment variables for all portable tools and loads .env.
.DESCRIPTION
    Purpose: Configure JAVA_HOME, KAFKA_HOME, NIFI_HOME, MYSQL_HOME, HADOOP_HOME (if present),
             PYSPARK_PYTHON, KAFKA_HEAP_OPTS, and PATH for the current PowerShell process only.
    Inputs:  .env (optional, if present in repo root), .tools/ directory.
    Outputs: Process-level environment variables (no system-wide or registry changes).
#>

$RepoRoot = Split-Path -Parent $PSScriptRoot
$ToolsDir = Join-Path $RepoRoot ".tools"

# Helper to find the single extracted folder inside a tool directory (e.g. .tools/jdk/jdk-21.0.x)
function Get-ToolHome {
    param([string]$ParentDir)
    if (-not (Test-Path $ParentDir)) { return $null }
    $sub = Get-ChildItem -Path $ParentDir -Directory | Select-Object -First 1
    if ($sub) { return $sub.FullName }
    return $null
}

$javaHome   = Get-ToolHome (Join-Path $ToolsDir "jdk")
$kafkaHome  = Get-ToolHome (Join-Path $ToolsDir "kafka")
$nifiHome   = Get-ToolHome (Join-Path $ToolsDir "nifi")
$mysqlHome  = Get-ToolHome (Join-Path $ToolsDir "mysql")
$uvDir      = Join-Path $ToolsDir "uv"
$hadoopHome = Join-Path $ToolsDir "hadoop"
$venvBin    = Join-Path $RepoRoot ".venv\Scripts"

if ($javaHome)  { $env:JAVA_HOME  = $javaHome }
if ($kafkaHome) { $env:KAFKA_HOME = $kafkaHome }
if ($nifiHome)  { $env:NIFI_HOME  = $nifiHome }
if ($mysqlHome) { $env:MYSQL_HOME = $mysqlHome }

# Only set HADOOP_HOME if winutils was needed and installed
if (Test-Path (Join-Path $hadoopHome "bin\winutils.exe")) {
    $env:HADOOP_HOME = $hadoopHome
}

# Tell PySpark to use the project's virtual environment Python
$venvPython = Join-Path $venvBin "python.exe"
if (Test-Path $venvPython) {
    $env:PYSPARK_PYTHON = $venvPython
    $env:PYSPARK_DRIVER_PYTHON = $venvPython
}

# Limit Kafka JVM heap so it runs comfortably alongside NiFi and Spark on 16 GB RAM
$env:KAFKA_HEAP_OPTS = "-Xmx1G"

# Prepend portable tool bin directories to PATH for this process only
$extraPaths = @()
if (Test-Path $venvBin) { $extraPaths += $venvBin }
if (Test-Path $uvDir)   { $extraPaths += $uvDir }
if ($javaHome)          { $extraPaths += (Join-Path $javaHome "bin") }
if ($kafkaHome)         { $extraPaths += (Join-Path $kafkaHome "bin\windows") }
if ($nifiHome)          { $extraPaths += (Join-Path $nifiHome "bin") }
if ($mysqlHome)         { $extraPaths += (Join-Path $mysqlHome "bin") }
if ($env:HADOOP_HOME)   { $extraPaths += (Join-Path $env:HADOOP_HOME "bin") }

if ($extraPaths.Count -gt 0) {
    $env:PATH = ($extraPaths -join ";") + ";" + $env:PATH
}

# Load .env variables into the current process
$envFile = Join-Path $RepoRoot ".env"
if (Test-Path $envFile) {
    Get-Content $envFile | ForEach-Object {
        $line = $_.Trim()
        if ($line -and -not $line.StartsWith("#")) {
            $parts = $line -split "=", 2
            if ($parts.Count -eq 2) {
                $key = $parts[0].Trim()
                $val = $parts[1].Trim()
                [System.Environment]::SetEnvironmentVariable($key, $val, "Process")
            }
        }
    }
}
