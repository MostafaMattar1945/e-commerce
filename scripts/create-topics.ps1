<#
.SYNOPSIS
    Creates the required Kafka topics idempotently.
.DESCRIPTION
    Purpose: Creates raw-events (3 partitions), clean-events (3 partitions), and
             rejected-events (1 partition) using --if-not-exists.
    Inputs:  .env (KAFKA_BOOTSTRAP, TOPIC_RAW, TOPIC_CLEAN, TOPIC_REJECTED)
    Outputs: Kafka topics created and listed.
#>

$ErrorActionPreference = "Stop"
. (Join-Path $PSScriptRoot "env.ps1")

$topicsBat = Join-Path $env:KAFKA_HOME "bin\windows\kafka-topics.bat"
$bootstrap = if ($env:KAFKA_BOOTSTRAP) { $env:KAFKA_BOOTSTRAP } else { "localhost:9092" }

$topics = @(
    @{ Name = $(if ($env:TOPIC_RAW) { $env:TOPIC_RAW } else { "raw-events" }); Partitions = 3 },
    @{ Name = $(if ($env:TOPIC_CLEAN) { $env:TOPIC_CLEAN } else { "clean-events" }); Partitions = 3 },
    @{ Name = $(if ($env:TOPIC_REJECTED) { $env:TOPIC_REJECTED } else { "rejected-events" }); Partitions = 1 }
)

foreach ($t in $topics) {
    Write-Host "[topic] Ensuring $($t.Name) (partitions=$($t.Partitions))..."
    & $topicsBat --bootstrap-server $bootstrap --create --if-not-exists `
        --topic $t.Name --partitions $t.Partitions --replication-factor 1
    if ($LASTEXITCODE -ne 0) { throw "Failed creating topic $($t.Name)" }
}

Write-Host "`nCurrent topics:"
& $topicsBat --bootstrap-server $bootstrap --list
