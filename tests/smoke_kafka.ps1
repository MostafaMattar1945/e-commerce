<#
.SYNOPSIS
    Smoke test for Kafka: creates a test topic, produces 1 message, and consumes it back.
.DESCRIPTION
    Purpose: Verifies Kafka broker is healthy and can produce/consume messages.
    Inputs:  None
    Outputs: Exits 0 if message round-trips, non-zero otherwise.
#>

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
. (Join-Path $RepoRoot "scripts\env.ps1")

$bootstrap   = if ($env:KAFKA_BOOTSTRAP) { $env:KAFKA_BOOTSTRAP } else { "localhost:9092" }
$topicsBat   = Join-Path $env:KAFKA_HOME "bin\windows\kafka-topics.bat"
$producerBat = Join-Path $env:KAFKA_HOME "bin\windows\kafka-console-producer.bat"
$consumerBat = Join-Path $env:KAFKA_HOME "bin\windows\kafka-console-consumer.bat"
$testTopic   = "smoke-test-topic"
$payload     = "smoke-ok-$(Get-Date -Format 'yyyyMMddHHmmss')"

& $topicsBat --bootstrap-server $bootstrap --create --if-not-exists --topic $testTopic --partitions 1 --replication-factor 1 | Out-Null

$payload | & $producerBat --bootstrap-server $bootstrap --topic $testTopic | Out-Null
$ErrorActionPreference = "Continue"
$received = & $consumerBat --bootstrap-server $bootstrap --topic $testTopic --from-beginning --timeout-ms 5000 2>$null
$ErrorActionPreference = "Stop"

if ($received -match [regex]::Escape($payload)) {
    Write-Host "[PASS] Kafka smoke test passed: '$payload' round-tripped."
} else {
    throw "[FAIL] Kafka smoke test failed. Expected '$payload', got: $received"
}
