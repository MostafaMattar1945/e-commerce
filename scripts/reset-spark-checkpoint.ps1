$target = Join-Path (Split-Path -Parent $PSScriptRoot) "spark_checkpoint_sqlite"
if (-not (Test-Path $target)) {
    Write-Host "spark_checkpoint_sqlite/ does not exist."
    exit 0
}
$ans = Read-Host "Delete spark_checkpoint_sqlite/ (keeps ecommerce_analytics.db)? [y/N]"
if ($ans -eq "y" -or $ans -eq "Y") {
    Remove-Item -Path $target -Recurse -Force
    Write-Host "Deleted spark_checkpoint_sqlite/."
} else {
    Write-Host "Aborted."
}
