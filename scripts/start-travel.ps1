# Start the existing G01 serving containers without recreating storage.
$ErrorActionPreference = 'Stop'
function Start-TravelServices([string[]] $Services) {
    $names = $Services | ForEach-Object { "travel-lakehouse-g01-$_-1" }
    docker start $names
    if ($LASTEXITCODE -ne 0) { throw "Cannot start G01 services: $Services" }
    $deadline = (Get-Date).AddMinutes(3)
    do {
        $health = @(docker inspect --format '{{.State.Health.Status}}' $names)
        if ($LASTEXITCODE -ne 0) { throw 'Cannot inspect G01 services' }
        if (($health -eq 'healthy').Count -eq $names.Count) { return }
        Start-Sleep -Seconds 3
    } while ((Get-Date) -lt $deadline)
    throw "G01 services not ready: $Services"
}

Start-TravelServices @('postgres', 'minio', 'qdrant')
Start-TravelServices @('trino')
Start-TravelServices @('api')
$url = 'http://localhost:8000/api/v1/analytics/events'
try {
    $events = Invoke-RestMethod $url -TimeoutSec 30
} catch {
    if ($_.Exception.Response.StatusCode -ne 503) { throw }
    # Docker Desktop can start the API before Trino after a reboot.
    docker restart travel-lakehouse-g01-api-1
    if ($LASTEXITCODE -ne 0) { throw 'API restart failed' }
    Start-TravelServices @('api')
    $events = Invoke-RestMethod $url -TimeoutSec 30
}
if (!$events.items.Count) { throw 'No analytics events returned' }
Start-TravelServices @('frontend')
Write-Output "Analytics events: $($events.items.Count)"
Write-Output 'http://localhost:5173/market'
Write-Output 'http://localhost:5173/explore'
