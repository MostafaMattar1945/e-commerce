<#
.SYNOPSIS
    Resets local runtime state (.data/ and logs/) only when -Force is passed.
.DESCRIPTION
    Purpose: Safely wipes Kafka logs, MySQL data, Spark checkpoints, and logs
             after stopping services, requiring explicit -Force confirmation.
    Inputs:  -Force switch.
    Outputs: Clean .data/ and logs/ directories.
#>

param(
    [switch]$Force
)

if (-not $Force) {
    Write-Host "Dry-run: pass -Force to stop services and wipe .data/ and logs/."
    exit 0
}

$RepoRoot = Split-Path -Parent $PSScriptRoot
& (Join-Path $PSScriptRoot "stop-all.ps1")

foreach ($dir in @(".data", "logs")) {
    $target = Join-Path $RepoRoot $dir
    if (Test-Path $target) {
        Remove-Item -Path $target -Recurse -Force
        Write-Host "[reset] Removed $target"
    }
}
Write-Host "Reset complete. Run scripts\start-all.ps1 to re-initialize."
