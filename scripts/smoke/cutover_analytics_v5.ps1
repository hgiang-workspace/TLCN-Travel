param(
    [string]$ApiBaseUrl = 'http://localhost:8000',
    [switch]$Diagnose
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$taskRoot = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$compose = @('--env-file', '.env', '-f', 'infra/compose/compose.lakehouse.yaml')
$appCompose = $compose + @('-f', 'infra/compose/compose.app.yaml')
$manifestPath = Join-Path $taskRoot 'configs/serving/business_analytics.json'

function Assert-Check([bool]$Condition, [string]$Message) {
    if (-not $Condition) { throw $Message }
}

function Get-ApiJson([string]$Path) {
    Add-Type -AssemblyName System.Net.Http
    $client = New-Object System.Net.Http.HttpClient
    $client.Timeout = [TimeSpan]::FromSeconds(30)
    $response = $null
    try {
        try {
            $response = $client.GetAsync("$($ApiBaseUrl.TrimEnd('/'))$Path").GetAwaiter().GetResult()
            $bytes = $response.Content.ReadAsByteArrayAsync().GetAwaiter().GetResult()
        }
        catch { throw "GET $Path failed: $($_.Exception.GetBaseException().Message)" }
        $body = [Text.Encoding]::UTF8.GetString($bytes)
        if (-not $response.IsSuccessStatusCode) {
            $detail = if ($body.Length -gt 2000) { $body.Substring(0, 2000) } else { $body }
            throw "HTTP $([int]$response.StatusCode) GET $Path : $detail"
        }
        return $body | ConvertFrom-Json
    }
    finally {
        if ($null -ne $response) { $response.Dispose() }
        $client.Dispose()
    }
}

function Start-Api {
    docker compose @appCompose up -d --build --no-deps api
    if ($LASTEXITCODE -ne 0) { throw 'API build/start failed.' }
    for ($attempt = 0; $attempt -lt 30; $attempt++) {
        try { if ((Get-ApiJson '/health').status -eq 'ok') { return } }
        catch { }
        Start-Sleep -Seconds 2
    }
    throw 'API did not become ready; inspect api logs.'
}

function Set-Manifest([string]$Source) {
    # Replace the existing file atomically on the same filesystem.
    $staged = Join-Path (Split-Path $manifestPath) ('analytics-stage-' + [guid]::NewGuid().ToString('N') + '.json')
    # Windows PowerShell can bind $null to an empty String for .NET methods.
    # Supply a real backup path rather than an invalid empty backup filename.
    $replaceBackup = Join-Path $taskRoot ('artifacts/analytics-replace-backup-' + [guid]::NewGuid().ToString('N') + '.json')
    try {
        Copy-Item -LiteralPath $Source -Destination $staged
        [IO.File]::Replace($staged, $manifestPath, $replaceBackup)
    }
    finally { if (Test-Path -LiteralPath $staged) { Remove-Item -LiteralPath $staged } }
}

function Compare-Rows($Before, $After, [string[]]$Fields, [string]$Key, [string]$Name) {
    $oldJson = ConvertTo-Json -InputObject @($Before | Sort-Object $Key | Select-Object $Fields) -Depth 20 -Compress
    $newJson = ConvertTo-Json -InputObject @($After | Sort-Object $Key | Select-Object $Fields) -Depth 20 -Compress
    Assert-Check ($oldJson -ceq $newJson) "API values differ: $Name"
}

function Get-CurrentApi([string]$ExpectedRelease) {
    $points = Get-ApiJson '/api/v1/weather/points'
    $series = Get-ApiJson '/api/v1/trends/series'
    $events = Get-ApiJson '/api/v1/analytics/events'
    foreach ($payload in @($points, $series, $events)) {
        $metadata = $payload.PSObject.Properties['gold_release_id']
        Assert-Check ($null -ne $metadata -and $metadata.Value -eq $ExpectedRelease) 'Current API has not selected the active manifest; baseline capture is unsafe.'
    }
    return [pscustomobject]@{ points = $points; series = $series; events = $events }
}

Push-Location -LiteralPath $taskRoot
try {
    New-Item -ItemType Directory -Path artifacts -Force | Out-Null
    if ($Diagnose) {
        Write-Host 'Read-only diagnosis: no tests, rebuild, manifest switch or Gold writes.'
        $checks = @()
        foreach ($path in @('/health', '/api/v1/weather/points', '/api/v1/trends/series', '/api/v1/analytics/events')) {
            $row = [ordered]@{ path = $path; success = $false }
            try {
                $payload = Get-ApiJson $path
                $row.success = $true
                foreach ($name in @('status','serving_backend','gold_release_id','gold_namespace','source_point_count','series_count','event_count')) {
                    if ($null -ne $payload.PSObject.Properties[$name]) { $row[$name] = $payload.$name }
                }
            }
            catch { $row['error'] = $_.Exception.Message }
            $checks += [pscustomobject]$row
        }
        $checks | ConvertTo-Json -Depth 6 | Set-Content -Encoding UTF8 artifacts/api-v5-diagnostics.json
        Get-Content artifacts/api-v5-diagnostics.json -Raw -Encoding UTF8
        Write-Host 'Inspecting only non-secret API settings, baked manifest and read-only source counts.'
        @'
import json
import os
from pathlib import Path

names = [
    'TRINO_HOST', 'TRINO_PORT', 'TRINO_CATALOG', 'TRINO_SCHEMA',
    'TRINO_HTTP_SCHEME', 'TRINO_REQUEST_TIMEOUT_SECONDS',
    'WEATHER_TRENDS_GOLD_BACKEND', 'BUSINESS_ANALYTICS_ENABLED', 'ANALYTICS_RELEASE_FILE',
]
result = {'settings': {name: os.getenv(name) for name in names}, 'readiness': []}

def causes(error):
    chain = []
    seen = set()
    while error is not None and id(error) not in seen and len(chain) < 5:
        seen.add(id(error))
        chain.append(type(error).__name__ + ': ' + str(error))
        error = error.__cause__ or error.__context__
    return chain

try:
    from travel_intelligence.api.analytics_sources import relation
    from travel_intelligence.api.config import ApiSettings
    from travel_intelligence.api.database import TrinoDatabase
    from travel_intelligence.common.analytics_release import load_release

    settings = ApiSettings.from_env()
    path = Path(settings.analytics_release_file)
    result['baked_manifest'] = json.loads(path.read_text(encoding='utf-8-sig'))
    release = load_release(path)
    database = TrinoDatabase(settings)
    for kind, group in [('weather', 'source_point_sk'), ('trends', 'normalization_group'), ('events', 'event_occurrence_sk')]:
        try:
            source, parameters = relation(kind, release)
            natural = group if kind == 'events' else 'ROW(' + group + ', period_start)'
            count_group = 'geo_id' if kind == 'events' else group
            rows = database.fetch_all(
                'SELECT count(*) AS row_count, count(DISTINCT ' + natural + ') AS unique_keys, '
                'count(DISTINCT ' + count_group + ') AS group_count FROM ' + source, parameters,
            )
            result['readiness'].append({'kind': kind, 'rows': rows})
        except Exception as error:
            result['readiness'].append({'kind': kind, 'errors': causes(error)})
except Exception as error:
    result['inspection_errors'] = causes(error)
print(json.dumps(result, ensure_ascii=True, indent=2, default=str))
'@ | docker compose @appCompose exec -T api python - |
            Set-Content -Encoding UTF8 artifacts/api-v5-runtime-diagnostic.txt
        if ($LASTEXITCODE -ne 0) { Write-Warning 'Could not inspect API container; see logs below.' }
        Get-Content artifacts/api-v5-runtime-diagnostic.txt -Raw -Encoding UTF8
        docker compose @appCompose logs --no-color --tail 100 api 2>&1 |
            Set-Content -Encoding UTF8 artifacts/api-v5-api.log
        Get-Content artifacts/api-v5-api.log -Tail 100 -Encoding UTF8
        return
    }
    Write-Host '[1/5] Testing V5 serving support and V2/V3 API regressions'
    $testTemp = Join-Path $taskRoot ('artifacts/pytest-api-v5-' + [guid]::NewGuid().ToString('N'))
    uv run python -m pytest tests/unit/test_analytics_v5_cutover.py `
        tests/unit/test_business_analytics.py tests/unit/test_weather_trends_cutover.py `
        tests/unit/test_weather_api.py -q -p no:cacheprovider --basetemp "$testTemp"
    if ($LASTEXITCODE -ne 0) { throw 'Tests failed; active serving pins were not changed.' }

    Write-Host '[2/5] Preparing six serving pins from accepted V5 receipts'
    $goldSmoke = Get-Content artifacts/gold-b2b-v5-smoke.json -Raw -Encoding UTF8 | ConvertFrom-Json
    Assert-Check ($goldSmoke.status -eq 'PASS') 'Gold V5 is not accepted.'
    $release = [string]$goldSmoke.gold_release_id
    uv run python -m scripts.gold.publish_simple_analytics --expected-release-id "$release"
    if ($LASTEXITCODE -ne 0) { throw 'V5 receipt validation failed; serving was not changed.' }
    $previous = Get-Content -LiteralPath $manifestPath -Raw -Encoding UTF8 | ConvertFrom-Json
    $target = Get-Content artifacts/business-analytics-v5-candidate.json -Raw -Encoding UTF8 | ConvertFrom-Json

    Write-Host '[3/5] Comparing every projected Weather/Search/Event row through Trino'
    $trino = [string](docker compose @compose ps -q trino)
    if ($LASTEXITCODE -ne 0 -or -not $trino.Trim()) { throw 'Trino is not running.' }
    $trino = $trino.Trim()
    docker cp artifacts/api-v5-projections.sql "${trino}:/tmp/api-v5-projections.sql"
    if ($LASTEXITCODE -ne 0) { throw 'Projection SQL copy failed.' }
    docker exec $trino trino --output-format CSV_HEADER --file /tmp/api-v5-projections.sql |
        Set-Content -Encoding UTF8 artifacts/api-v5-projections.csv
    if ($LASTEXITCODE -ne 0) { throw 'Trino reconciliation failed; serving was not changed.' }
    uv run python -m scripts.gold.publish_simple_analytics --expected-release-id "$release" --verify-reconcile
    if ($LASTEXITCODE -ne 0) { throw 'Projected values or grains differ; serving was not changed.' }

    Write-Host '[4/5] Capturing API values and switching the whole source group'
    try {
        $baseline = Get-CurrentApi $previous.release_id
    }
    catch {
        Write-Warning "Current API baseline is unavailable: $($_.Exception.Message)"
        Write-Host 'Reinitializing API once with the existing manifest. V5 pins are not active yet.'
        # Startup selection is cached. A now-ready Trino does not replace a legacy
        # fallback until API startup is run again. Never skip baseline comparison.
        Start-Api
        try { $baseline = Get-CurrentApi $previous.release_id }
        catch {
            Write-Warning 'API still cannot select the existing release. Manifest was not switched; inspect startup logs.'
            docker compose @appCompose logs --no-color --tail 100 api
            throw
        }
    }
    $oldPoints = $baseline.points
    $oldSeries = $baseline.series
    $oldEvents = $baseline.events
    $point = [Uri]::EscapeDataString([string]$oldPoints.items[0].source_point_sk)
    $group = [Uri]::EscapeDataString([string]$oldSeries.items[0].normalization_group)
    $oldWeather = Get-ApiJson "/api/v1/weather/monthly?source_point_sk=$point"
    $oldTrends = Get-ApiJson "/api/v1/trends/monthly?normalization_group=$group"
    $eventGeo = [string]$oldEvents.items[0].geo_id
    $eventSeries = @($oldSeries.items | Where-Object { $_.geo_id -eq $eventGeo })
    Assert-Check ($eventSeries.Count -gt 0) 'No search group for the selected event geography.'
    $eventGroup = [Uri]::EscapeDataString([string]$eventSeries[0].normalization_group)
    $eventPath = "/api/v1/analytics/search-monthly?normalization_group=$eventGroup&event_padding=3"
    $weatherEventPath = "/api/v1/analytics/weather-events?source_point_sk=$point&geo_id=$([Uri]::EscapeDataString($eventGeo))&padding_months=3"
    $oldEventSearch = Get-ApiJson $eventPath
    $oldEventWeather = Get-ApiJson $weatherEventPath
    $backup = Join-Path $taskRoot ('artifacts/analytics-before-v5-' + [guid]::NewGuid().ToString('N') + '.json')
    Copy-Item -LiteralPath $manifestPath -Destination $backup
    $previousEnabled = [Environment]::GetEnvironmentVariable('BUSINESS_ANALYTICS_ENABLED', 'Process')
    $previousBackend = [Environment]::GetEnvironmentVariable('WEATHER_TRENDS_GOLD_BACKEND', 'Process')
    $switched = $false
    try {
        $env:BUSINESS_ANALYTICS_ENABLED = 'true'
        # Existing startup selector; the validated manifest chooses V5.
        $env:WEATHER_TRENDS_GOLD_BACKEND = 'conformed_v2'
        Set-Manifest (Join-Path $taskRoot 'artifacts/business-analytics-v5-candidate.json')
        $switched = $true
        Start-Api
        $points = Get-ApiJson '/api/v1/weather/points'
        $series = Get-ApiJson '/api/v1/trends/series'
        $events = Get-ApiJson '/api/v1/analytics/events'
        $weather = Get-ApiJson "/api/v1/weather/monthly?source_point_sk=$point"
        $trends = Get-ApiJson "/api/v1/trends/monthly?normalization_group=$group"
        $combined = Get-ApiJson "/api/v1/analytics/search-monthly?normalization_group=$group&source_point_sk=$point"
        $eventSearch = Get-ApiJson $eventPath
        $eventWeather = Get-ApiJson $weatherEventPath
        foreach ($payload in @($points, $series, $events, $weather, $trends, $combined, $eventSearch, $eventWeather)) {
            Assert-Check ($payload.gold_release_id -eq $release -and $payload.serving_backend -eq 'conformed_v5') 'API did not select the complete V5 source group.'
            Assert-Check ($payload.gold_namespace -eq $target.namespace) 'API namespace differs.'
            foreach ($pin in $target.snapshots.PSObject.Properties) {
                Assert-Check ($payload.gold_table_snapshots.($pin.Name) -ceq $pin.Value) 'API snapshot pins differ.'
            }
        }
        Compare-Rows $oldPoints.items $points.items @('source_point_sk','location_label_raw','latitude','longitude','first_month','last_month','month_count','years') 'source_point_sk' 'all weather points'
        Compare-Rows $oldSeries.items $series.items @('normalization_group','geo_id','geo_name','keyword','request_start','request_end','first_month','last_month','point_count') 'normalization_group' 'all search groups'
        Compare-Rows $oldEvents.items $events.items @('event_sk','event_occurrence_sk','geo_id','event_name','start_date','end_date','source_url','date_precision','geography_mapping_status') 'event_occurrence_sk' 'all events'
        Compare-Rows $oldWeather.items $weather.items @('weather_month_sk','period_start','temperature_mean_c','rain_sum_mm','expected_days','available_days','valid_temperature_days','valid_rain_days','source_timezone') 'period_start' 'selected weather months'
        Compare-Rows $oldTrends.items $trends.items @('period_start','interest_score','geo_id','keyword','source_is_partial') 'period_start' 'selected search months'
        Compare-Rows $trends.items $combined.items @('period_start','interest_score') 'period_start' 'combined search scores'
        $monthFields = @('period_start','month','month_index','interest_score','temperature_mean_c','rain_sum_mm','has_search_observation','has_weather_observation','events','event_count')
        Compare-Rows $oldEventSearch.items $eventSearch.items $monthFields 'period_start' 'event search window'
        Compare-Rows $oldEventWeather.items $eventWeather.items $monthFields 'period_start' 'event weather window'
        Assert-Check ($points.source_point_count -eq 63 -and $series.series_count -eq 64 -and $events.event_count -eq 57) 'API coverage counts differ.'
        Assert-Check ($weather.point_count -eq 82 -and $trends.point_count -eq 82 -and $combined.point_count -eq 82) 'Monthly counts differ.'
        foreach ($payload in @($combined, $eventSearch, $eventWeather)) {
            Assert-Check ((@($payload.items.period_start | Sort-Object -Unique).Count) -eq $payload.point_count) 'Event join multiplied monthly rows.'
        }
    }
    catch {
        $failure = $_
        if ($switched) {
            Set-Manifest $backup
            Write-Warning 'V5 switch failed. Restored previous manifest; restarting API.'
            try {
                Start-Api
                $restored = Get-ApiJson '/api/v1/trends/series'
                Assert-Check ($restored.gold_release_id -eq $previous.release_id) 'Previous API release was not restored.'
            }
            catch { Write-Warning "Rollback verification failed: $_" }
        }
        throw $failure
    }
    finally {
        [Environment]::SetEnvironmentVariable('BUSINESS_ANALYTICS_ENABLED', $previousEnabled, 'Process')
        [Environment]::SetEnvironmentVariable('WEATHER_TRENDS_GOLD_BACKEND', $previousBackend, 'Process')
    }
    Write-Host '[5/5] Recording V5 API acceptance; frontend contracts are unchanged'
    [ordered]@{
        status = 'PASS'; checked_at_utc = [DateTime]::UtcNow.ToString('o')
        gold_release_id = $release; previous_release_id = $previous.release_id
        serving_backend = 'conformed_v5'; serving_table_count = 6; gold_model_table_count = 16
        all_projected_values_reconciled = $true; api_values_reconciled = $true
        weather_points = 63; search_groups = 64; mapped_events = 57
        selected_months = 82; api_cutover_performed = $true
        frontend_contract_changed = $false; browser_visual_verified = $false
        rollback_manifest = $backup
        scope = 'search_events_weather_only_other_apis_unchanged'
    } | ConvertTo-Json -Depth 5 | Set-Content -Encoding UTF8 artifacts/api-v5-cutover-smoke.json
    Get-Content artifacts/api-v5-cutover-smoke.json -Raw -Encoding UTF8
}
finally { Pop-Location }
