$ErrorActionPreference = 'Stop'

$repositoryRoot = Split-Path -Parent $PSScriptRoot
$exportRoot = Join-Path $repositoryRoot 'lakehouse-export'
New-Item -ItemType Directory -Force -Path $exportRoot | Out-Null

$containerId = docker compose ps -q spark-master
if (-not $containerId) {
    throw 'The Spark master container is not running. Start the Compose stack first.'
}

$paths = @('bronze', 'silver', 'reports', 'reference')
foreach ($path in $paths) {
    $source = "${containerId}:/opt/spark/work/lakehouse/$path"
    docker cp $source $exportRoot
    if ($LASTEXITCODE -ne 0) {
        throw "Could not export the $path lakehouse data."
    }
}

Write-Output "Exported Bronze, Silver, reports, and references to $exportRoot"
