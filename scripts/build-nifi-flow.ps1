<#
.SYNOPSIS
    Builds (or imports) the NiFi Ecom-ETL flow using nifi/build_flow.py.
.DESCRIPTION
    Purpose: Runs nifi/build_flow.py with .venv Python after loading .env.
    Inputs:  Optional --import flag.
    Outputs: NiFi Ecom-ETL process group running and nifi/flow-definition.json exported.
#>

$RepoRoot = Split-Path -Parent $PSScriptRoot
. (Join-Path $PSScriptRoot "env.ps1")

$pythonExe = Join-Path $RepoRoot ".venv\Scripts\python.exe"
$buildPy   = Join-Path $RepoRoot "nifi\build_flow.py"

& $pythonExe $buildPy @args
exit $LASTEXITCODE
