<#
.SYNOPSIS
    Runs spark/stream_analytics.py using the project's .venv Python.
.DESCRIPTION
    Purpose: Loads .env and tool paths (JAVA_HOME, PYSPARK_PYTHON) and starts
             Spark Structured Streaming analytics.
    Inputs:  Optional -v / --verbose flag forwarded to stream_analytics.py.
    Outputs: Streaming aggregations written to MySQL.
#>

$RepoRoot = Split-Path -Parent $PSScriptRoot
. (Join-Path $PSScriptRoot "env.ps1")

$pythonExe = Join-Path $RepoRoot ".venv\Scripts\python.exe"
$sparkPy   = Join-Path $RepoRoot "spark\stream_analytics.py"

& $pythonExe $sparkPy @args
exit $LASTEXITCODE
