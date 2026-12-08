<#
.SYNOPSIS
    Shows listening status and owning PIDs for Kafka, MySQL, NiFi, and Spark UI ports.
.DESCRIPTION
    Purpose: Quick health check for all pipeline ports (9092, 3307, 8443, 4040).
    Inputs:  None
    Outputs: Console table of service status.
#>

. (Join-Path $PSScriptRoot "env.ps1")

$mysqlPort = if ($env:MYSQL_PORT) { [int]$env:MYSQL_PORT } else { 3307 }
$services = @(
    @{ Name = "Kafka Broker"; Port = 9092 },
    @{ Name = "MySQL";        Port = $mysqlPort },
    @{ Name = "NiFi UI/API";  Port = 8443 },
    @{ Name = "Spark UI";     Port = 4040 }
)

foreach ($svc in $services) {
    $conn = Get-NetTCPConnection -LocalPort $svc.Port -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($conn) {
        $proc = Get-Process -Id $conn.OwningProcess -ErrorAction SilentlyContinue
        $pname = if ($proc) { $proc.ProcessName } else { "unknown" }
        Write-Host ("[UP]   {0,-15} port {1,-5} PID {2} ({3})" -f $svc.Name, $svc.Port, $conn.OwningProcess, $pname)
    } else {
        Write-Host ("[DOWN] {0,-15} port {1,-5}" -f $svc.Name, $svc.Port)
    }
}
