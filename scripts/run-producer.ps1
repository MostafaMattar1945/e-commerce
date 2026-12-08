<#
.SYNOPSIS
    Runs producer/producer.py using the project's .venv Python.
.DESCRIPTION
    Purpose: Convenience wrapper to load .env/paths and forward all arguments to producer.py.
    Inputs:  All CLI arguments forwarded to producer/producer.py.
    Outputs: Events published to Kafka raw-events topic.
#>

$RepoRoot = Split-Path -Parent $PSScriptRoot
. (Join-Path $PSScriptRoot "env.ps1")

$pythonExe  = Join-Path $RepoRoot ".venv\Scripts\python.exe"
$producerPy = Join-Path $RepoRoot "producer\producer.py"

& $pythonExe $producerPy @args
exit $LASTEXITCODE
