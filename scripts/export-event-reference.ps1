$ErrorActionPreference = 'Stop'

$repositoryRoot = Split-Path -Parent $PSScriptRoot
$referenceDirectory = Join-Path $repositoryRoot 'lakehouse\reference'
New-Item -ItemType Directory -Force -Path $referenceDirectory | Out-Null

$containerId = docker compose ps -q spark-master
if (-not $containerId) {
    throw 'The Spark master container is not running. Start the Compose stack first.'
}

$source = "${containerId}:/opt/spark/work/lakehouse/reference/historical_sales_events.json"
$destination = Join-Path $referenceDirectory 'historical_sales_events.json'
docker cp $source $destination
if ($LASTEXITCODE -ne 0) {
    throw 'Could not export the historical event reference from the Spark lakehouse volume.'
}

Write-Output "Exported event reference to $destination"
