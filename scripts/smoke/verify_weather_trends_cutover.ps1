param(
    [switch]$Deploy,
    [ValidateSet('conformed_v2', 'legacy')]
    [string]$Backend = 'conformed_v2',
    [string]$ApiBaseUrl = 'http://localhost:8000'
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

function Assert-Check([bool]$Condition, [string]$Message) {
    if (-not $Condition) { throw $Message }
}

function Get-ApiJson([string]$Path) {
    Invoke-RestMethod -Uri "$($ApiBaseUrl.TrimEnd('/'))$Path" -TimeoutSec 30
}

$taskRoot = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
Push-Location -LiteralPath $taskRoot
try {
    New-Item -ItemType Directory -Path artifacts -Force | Out-Null
    $testTemp = Join-Path $taskRoot (
        'artifacts/pytest-weather-trends-cutover-' + [guid]::NewGuid().ToString('N')
    )
    uv run python -m pytest `
        tests/unit/test_weather_api.py `
        tests/unit/test_weather_trends_cutover.py `
        tests/unit/test_api_tripadvisor_places.py `
        -q -p no:cacheprovider --basetemp "$testTemp"
    if ($LASTEXITCODE -ne 0) { throw 'Unit tests failed; API deployment was not started.' }

    if (-not $Deploy) {
        Write-Output 'Tests passed. Use -Deploy to rebuild the API and verify live endpoints.'
        return
    }

    $previousBackend = [Environment]::GetEnvironmentVariable(
        'WEATHER_TRENDS_GOLD_BACKEND', 'Process'
    )
    try {
        $env:WEATHER_TRENDS_GOLD_BACKEND = $Backend
        docker compose --env-file .env `
            -f infra/compose/compose.lakehouse.yaml `
            -f infra/compose/compose.app.yaml `
            up -d --build --no-deps api
        if ($LASTEXITCODE -ne 0) { throw 'API build/start failed.' }
    }
    finally {
        [Environment]::SetEnvironmentVariable(
            'WEATHER_TRENDS_GOLD_BACKEND', $previousBackend, 'Process'
        )
    }

    $available = $false
    for ($attempt = 0; $attempt -lt 30; $attempt++) {
        try {
            $health = Invoke-RestMethod `
                -Uri "$($ApiBaseUrl.TrimEnd('/'))/health" -TimeoutSec 3
            if ($health.status -eq 'ok') { $available = $true; break }
        }
        catch { }
        Start-Sleep -Seconds 2
    }
    Assert-Check $available 'API did not become available. Inspect compose logs for api.'

    $points = Get-ApiJson '/api/v1/weather/points'
    $series = Get-ApiJson '/api/v1/trends/series'
    foreach ($payload in @($points, $series)) {
        Assert-Check ($payload.serving_backend -eq $Backend) (
            "Requested $Backend but API serves $($payload.serving_backend). " +
            'Startup may have retained legacy because candidate pins were unavailable.'
        )
    }
    Assert-Check ($points.source_point_count -eq 63) 'Expected 63 weather points.'
    Assert-Check ($series.series_count -eq 64) 'Expected 64 Trends series.'
    Assert-Check ((@($points.items).Count) -eq 63) 'Weather item count differs.'
    Assert-Check ((@($series.items).Count) -eq 64) 'Trends item count differs.'
    Assert-Check (($points.items | Measure-Object month_count -Sum).Sum -eq 5166) `
        'Weather month counts differ from the reconciled release.'
    Assert-Check (($series.items | Measure-Object point_count -Sum).Sum -eq 5248) `
        'Trends month counts differ from the reconciled release.'

    $pointId = [Uri]::EscapeDataString([string]$points.items[0].source_point_sk)
    $groupId = [Uri]::EscapeDataString([string]$series.items[0].normalization_group)
    $weather = Get-ApiJson "/api/v1/weather/monthly?source_point_sk=$pointId"
    $trends = Get-ApiJson "/api/v1/trends/monthly?normalization_group=$groupId"
    $year = Get-ApiJson "/api/v1/weather/monthly?source_point_sk=$pointId&year=2020"
    Assert-Check ($weather.point_count -eq 82) 'Expected 82 weather months.'
    Assert-Check ($trends.point_count -eq 82) 'Expected 82 Trends months.'
    Assert-Check ($year.point_count -eq 12) 'Weather year filter must return 12 months.'

    $release = 'sha256:687933bdf7f8d4107344102651d39fb4daa0d06eab6fd214e9b8a170309d90b8'
    foreach ($payload in @($points, $series, $weather, $trends, $year)) {
        Assert-Check ($payload.serving_backend -eq $Backend) 'Mixed serving backends.'
        Assert-Check ($payload.gold_snapshot_id -is [string]) 'Snapshot must be a string.'
        if ($Backend -eq 'conformed_v2') {
            Assert-Check ($payload.gold_release_id -eq $release) 'Mixed Gold releases.'
            Assert-Check ($payload.gold_namespace -eq 'travel.gold_candidate_conformed_v2') `
                'Unexpected candidate namespace.'
        }
    }

    $evidence = [ordered]@{
        status = 'PASS'
        checked_at_utc = [DateTime]::UtcNow.ToString('o')
        serving_backend = $Backend
        gold_release_id = $(if ($Backend -eq 'conformed_v2') { $release } else { $null })
        weather_point_count = $points.source_point_count
        trends_series_count = $series.series_count
        represented_weather_months = 5166
        represented_trends_months = 5248
        selected_weather_months = $weather.point_count
        selected_trends_months = $trends.point_count
        selected_weather_year_months = $year.point_count
        weather_gold_snapshot_id = $weather.gold_snapshot_id
        trends_gold_snapshot_id = $trends.gold_snapshot_id
        scope = 'weather_and_trends_only_other_sources_unchanged'
    }
    $evidence | ConvertTo-Json -Depth 5 |
        Set-Content -Encoding UTF8 artifacts/weather-trends-cutover-smoke.json
    [pscustomobject]$evidence | Format-List
}
finally {
    Pop-Location
}
