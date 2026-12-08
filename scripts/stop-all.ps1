<#
.SYNOPSIS
    Stops portable Kafka, MySQL, and NiFi processes cleanly.
.DESCRIPTION
    Purpose: Stops background services started by start-all.ps1 using PID files and port listeners.
    Inputs:  .data/pids/*.pid
    Outputs: Stops processes and removes PID files.
#>

$RepoRoot = Split-Path -Parent $PSScriptRoot
. (Join-Path $PSScriptRoot "env.ps1")
$PidsDir = Join-Path $RepoRoot ".data\pids"

function Stop-ByPort {
    param([int]$Port, [string]$Name)
    $conns = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue
    foreach ($c in $conns) {
        try {
            Stop-Process -Id $c.OwningProcess -Force -ErrorAction SilentlyContinue
            Write-Host "[stop] Stopped $Name (PID $($c.OwningProcess) on port $Port)"
        } catch {}
    }
}

# Stop MySQL cleanly via mysqladmin if available
$mysqlPort = if ($env:MYSQL_PORT) { [int]$env:MYSQL_PORT } else { 3307 }
$mysqlAdmin = Join-Path $env:MYSQL_HOME "bin\mysqladmin.exe"
if (Test-Path $mysqlAdmin) {
    & $mysqlAdmin -h 127.0.0.1 -P $mysqlPort -u root shutdown 2>$null
}
Stop-ByPort -Port $mysqlPort -Name "MySQL"

# Stop Kafka
Stop-ByPort -Port 9092 -Name "Kafka"
Stop-ByPort -Port 9093 -Name "Kafka Controller"

# Stop NiFi if running
Stop-ByPort -Port 8443 -Name "NiFi"

if (Test-Path $PidsDir) {
    Remove-Item (Join-Path $PidsDir "*.pid") -Force -ErrorAction SilentlyContinue
}
Write-Host "All services stopped."
