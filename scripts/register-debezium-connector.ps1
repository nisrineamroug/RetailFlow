$ErrorActionPreference = 'Stop'

$repositoryRoot = Split-Path -Parent $PSScriptRoot
$envFile = Join-Path $repositoryRoot '.env'
if (-not (Test-Path -LiteralPath $envFile)) {
    throw 'Missing .env. Copy .env.example to .env and configure local values first.'
}

$envValues = @{}
foreach ($line in Get-Content -LiteralPath $envFile) {
    $trimmedLine = $line.Trim()
    if (-not $trimmedLine -or $trimmedLine.StartsWith('#')) {
        continue
    }

    $parts = $trimmedLine -split '=', 2
    if ($parts.Count -eq 2) {
        $envValues[$parts[0].Trim()] = $parts[1].Trim()
    }
}

foreach ($requiredName in @('POSTGRES_DB', 'POSTGRES_USER', 'POSTGRES_PASSWORD')) {
    if (-not $envValues.ContainsKey($requiredName) -or -not $envValues[$requiredName]) {
        throw "Missing $requiredName in .env."
    }
}

$connectorName = 'retailflow-postgres-connector'
$connectUrl = 'http://localhost:8083'
$config = [ordered]@{
    'connector.class' = 'io.debezium.connector.postgresql.PostgresConnector'
    'tasks.max' = '1'
    'database.hostname' = 'postgres'
    'database.port' = '5432'
    'database.user' = $envValues['POSTGRES_USER']
    'database.password' = $envValues['POSTGRES_PASSWORD']
    'database.dbname' = $envValues['POSTGRES_DB']
    'topic.prefix' = 'retailflow'
    'plugin.name' = 'pgoutput'
    'slot.name' = 'retailflow_slot'
    'publication.name' = 'retailflow_publication'
    'publication.autocreate.mode' = 'filtered'
    'table.include.list' = 'public.products,public.inventory'
    'snapshot.mode' = 'initial'
    'tombstones.on.delete' = 'false'
}

for ($attempt = 1; $attempt -le 30; $attempt++) {
    try {
        Invoke-RestMethod -Uri $connectUrl -Method Get | Out-Null
        break
    }
    catch {
        if ($attempt -eq 30) {
            throw "Kafka Connect did not become ready at $connectUrl`: $($_.Exception.Message)"
        }
        Start-Sleep -Seconds 2
    }
}

$existingConnectors = Invoke-RestMethod -Uri "$connectUrl/connectors" -Method Get
if ($existingConnectors -contains $connectorName) {
    $body = $config | ConvertTo-Json -Depth 5
    Invoke-RestMethod -Uri "$connectUrl/connectors/$connectorName/config" -Method Put -ContentType 'application/json' -Body $body | Out-Null
    Write-Output "Updated connector configuration: $connectorName"
}
else {
    $payload = [ordered]@{
        name = $connectorName
        config = $config
    } | ConvertTo-Json -Depth 5
    Invoke-RestMethod -Uri "$connectUrl/connectors" -Method Post -ContentType 'application/json' -Body $payload | Out-Null
    Write-Output "Registered connector: $connectorName"
}

$status = $null
for ($attempt = 1; $attempt -le 30; $attempt++) {
    try {
        $status = Invoke-RestMethod -Uri "$connectUrl/connectors/$connectorName/status" -Method Get
    }
    catch {
        $response = $_.Exception.Response
        if (-not $response -or [int]$response.StatusCode -ne 404) {
            throw
        }
    }

    if ($status -and $status.connector.state -eq 'FAILED') {
        $details = ($status.tasks | ForEach-Object { "$($_.id): $($_.state) $($_.trace)" }) -join "`n"
        throw "Debezium connector failed to start. $details"
    }

    if ($status -and $status.connector.state -eq 'RUNNING' -and
        @($status.tasks).Count -gt 0 -and
        @($status.tasks | Where-Object { $_.state -ne 'RUNNING' }).Count -eq 0) {
        break
    }

    if ($attempt -eq 30) {
        $state = if ($status) { $status.connector.state } else { 'not available' }
        throw "Debezium connector did not reach RUNNING state within 60 seconds. Current state: $state"
    }

    Start-Sleep -Seconds 2
}

Write-Output "Connector state: $($status.connector.state)"
