<#
.SYNOPSIS
    Starts portable Kafka (KRaft) and MySQL in the background (idempotent).
.DESCRIPTION
    Purpose: Formats Kafka KRaft storage on first run, starts Kafka broker on port 9092,
             initializes MySQL data directory on first run, starts mysqld on port 3307,
             creates database/user from .env, and applies sql/schema.sql and sql/views.sql.
    Inputs:  .env, config/kafka-server.properties, sql/schema.sql, sql/views.sql
    Outputs: Background processes for Kafka & MySQL, PIDs in .data/pids/, logs in logs/
#>

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
. (Join-Path $PSScriptRoot "env.ps1")

$LogsDir = Join-Path $RepoRoot "logs"
$PidsDir = Join-Path $RepoRoot ".data\pids"
$KafkaData = Join-Path $RepoRoot ".data\kafka-logs"
$MysqlData = Join-Path $RepoRoot ".data\mysql"

New-Item -ItemType Directory -Force -Path $LogsDir, $PidsDir, $KafkaData, $MysqlData | Out-Null

function Test-PortOpen {
    param([int]$Port)
    $conn = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue
    return ($null -ne $conn)
}

function Wait-ForPort {
    param([int]$Port, [string]$Name, [int]$TimeoutSec = 30)
    $elapsed = 0
    while (-not (Test-PortOpen -Port $Port)) {
        if ($elapsed -ge $TimeoutSec) {
            throw "$Name did not listen on port $Port within ${TimeoutSec}s. Check logs/."
        }
        Start-Sleep -Seconds 1
        $elapsed++
    }
}

# --- 1. Kafka (KRaft) ---
$kafkaConfig = Join-Path $RepoRoot "config\kafka-server.properties"
if (Test-PortOpen -Port 9092) {
    Write-Host "[skip] Kafka already listening on port 9092"
} else {
    $metaFile = Join-Path $KafkaData "meta.properties"
    if (-not (Test-Path $metaFile)) {
        Write-Host "[kafka] Formatting KRaft storage directory..."
        $storageBat = Join-Path $env:KAFKA_HOME "bin\windows\kafka-storage.bat"
        $clusterId = (& $storageBat random-uuid).Trim()
        if (-not $clusterId) { throw "Failed to generate Kafka cluster UUID" }
        & $storageBat format --standalone -t $clusterId -c $kafkaConfig
        if ($LASTEXITCODE -ne 0) { throw "kafka-storage.bat format failed" }
    }

    Write-Host "[kafka] Starting Kafka broker on port 9092..."
    $kafkaStart = Join-Path $env:KAFKA_HOME "bin\windows\kafka-server-start.bat"
    $kafkaLog   = Join-Path $LogsDir "kafka.log"
    $kafkaErr   = Join-Path $LogsDir "kafka.err.log"
    $p = Start-Process -FilePath $kafkaStart -ArgumentList "`"$kafkaConfig`"" `
        -WindowStyle Hidden -RedirectStandardOutput $kafkaLog -RedirectStandardError $kafkaErr -PassThru
    $p.Id | Out-File -FilePath (Join-Path $PidsDir "kafka.pid") -Encoding ascii
    Wait-ForPort -Port 9092 -Name "Kafka" -TimeoutSec 45
    Write-Host "[kafka] Up (PID $($p.Id))"
}

# --- 2. MySQL ---
$mysqlPort = if ($env:MYSQL_PORT) { [int]$env:MYSQL_PORT } else { 3307 }
if (Test-PortOpen -Port $mysqlPort) {
    Write-Host "[skip] MySQL already listening on port $mysqlPort"
} else {
    $mysqldExe = Join-Path $env:MYSQL_HOME "bin\mysqld.exe"
    $mysqlSys  = Join-Path $MysqlData "mysql"
    if (-not (Test-Path $mysqlSys)) {
        Write-Host "[mysql] Initializing insecure data directory..."
        & $mysqldExe --initialize-insecure --datadir="$MysqlData"
        if ($LASTEXITCODE -ne 0) { throw "mysqld --initialize-insecure failed" }
    }

    Write-Host "[mysql] Starting mysqld on port $mysqlPort..."
    $mysqlLog = Join-Path $LogsDir "mysql.log"
    $mysqlErr = Join-Path $LogsDir "mysql.err.log"
    $m = Start-Process -FilePath $mysqldExe `
        -ArgumentList "--port=$mysqlPort", "--datadir=`"$MysqlData`"", "--console" `
        -WindowStyle Hidden -RedirectStandardOutput $mysqlLog -RedirectStandardError $mysqlErr -PassThru
    $m.Id | Out-File -FilePath (Join-Path $PidsDir "mysql.pid") -Encoding ascii
    Wait-ForPort -Port $mysqlPort -Name "MySQL" -TimeoutSec 30
    Write-Host "[mysql] Up (PID $($m.Id))"
}

# --- 3. Provision DB, User, Schema, Views ---
$mysqlExe = Join-Path $env:MYSQL_HOME "bin\mysql.exe"
$dbName   = if ($env:MYSQL_DB) { $env:MYSQL_DB } else { "ecom_rt" }
$dbUser   = if ($env:MYSQL_USER) { $env:MYSQL_USER } else { "bigdata" }
$dbPass   = if ($env:MYSQL_PASSWORD) { $env:MYSQL_PASSWORD } else { "ChangeMe" }

Write-Host "[mysql] Ensuring database '$dbName' and user '$dbUser'..."
$initSql = @"
CREATE DATABASE IF NOT EXISTS ``$dbName``;
CREATE USER IF NOT EXISTS '$dbUser'@'127.0.0.1' IDENTIFIED BY '$dbPass';
CREATE USER IF NOT EXISTS '$dbUser'@'localhost' IDENTIFIED BY '$dbPass';
GRANT ALL PRIVILEGES ON ``$dbName``.* TO '$dbUser'@'127.0.0.1';
GRANT ALL PRIVILEGES ON ``$dbName``.* TO '$dbUser'@'localhost';
FLUSH PRIVILEGES;
"@
$initSql | & $mysqlExe -h 127.0.0.1 -P $mysqlPort -u root
if ($LASTEXITCODE -ne 0) { throw "Failed to initialize MySQL database/user" }

Write-Host "[mysql] Applying sql/schema.sql and sql/views.sql..."
Get-Content (Join-Path $RepoRoot "sql\schema.sql") -Raw | & $mysqlExe -h 127.0.0.1 -P $mysqlPort -u root $dbName
if ($LASTEXITCODE -ne 0) { throw "Failed to apply sql/schema.sql" }

Get-Content (Join-Path $RepoRoot "sql\views.sql") -Raw | & $mysqlExe -h 127.0.0.1 -P $mysqlPort -u root $dbName
if ($LASTEXITCODE -ne 0) { throw "Failed to apply sql/views.sql" }

Write-Host "`nAll services started. Run 'scripts\status.ps1' to verify."
