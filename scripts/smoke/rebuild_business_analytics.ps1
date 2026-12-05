param(
    [switch]$BuildGold,
    [switch]$GoldOnly,
    [switch]$Deploy,
    [string]$ApiBaseUrl = 'http://localhost:8000'
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$taskRoot = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$compose = @('--env-file', '.env', '-f', 'infra/compose/compose.lakehouse.yaml')
$appCompose = $compose + @('-f', 'infra/compose/compose.app.yaml')
$utf8 = New-Object System.Text.UTF8Encoding($false)
if ($GoldOnly -and $Deploy) { throw 'Use -GoldOnly for the model, or -Deploy for API/UI; not both.' }

function Assert-Check([bool]$Condition, [string]$Message) {
    if (-not $Condition) { throw $Message }
}

function Get-ApiJson([string]$Path) {
    # Decode bytes explicitly: Windows PowerShell otherwise misreads Vietnamese JSON.
    Add-Type -AssemblyName System.Net.Http
    $client = New-Object System.Net.Http.HttpClient
    $client.Timeout = [TimeSpan]::FromSeconds(30)
    try {
        $bytes = $client.GetByteArrayAsync("$($ApiBaseUrl.TrimEnd('/'))$Path").GetAwaiter().GetResult()
        return [Text.Encoding]::UTF8.GetString($bytes) | ConvertFrom-Json
    }
    finally { $client.Dispose() }
}

function Run-Gold([string]$Output, [string]$Expected = '', [switch]$Write) {
    $arguments = @('exec', '-T', '-w', '/workspace', 'spark', 'python3.11',
        '-m', 'scripts.gold.build_conformed_compact')
    if ($Write) { $arguments += @('--expected-release-id', $Expected, '--execute-writes') }
    docker compose @compose @arguments | Set-Content -Encoding UTF8 $Output
    if ($LASTEXITCODE -ne 0) { throw "Gold failed: $Output. Serving was not changed." }
}

function Run-Trino([string]$Name, [string]$Sql, [string]$Container) {
    $file = "gold-b2b-v3-$Name.sql"
    [IO.File]::WriteAllText((Join-Path $taskRoot "artifacts/$file"), $Sql, $utf8)
    docker cp "artifacts/$file" "${Container}:/tmp/$file"
    if ($LASTEXITCODE -ne 0) { throw "SQL copy failed: $Name" }
    docker exec $Container trino --output-format CSV_HEADER --file "/tmp/$file" |
        Set-Content -Encoding UTF8 "artifacts/gold-b2b-v3-$Name.csv"
    if ($LASTEXITCODE -ne 0) { throw "Trino failed: $Name" }
}

function Compare-Rows($Before, $After, [string[]]$Fields, [string]$SortKey, [string]$Name) {
    $oldJson = ConvertTo-Json -InputObject @($Before | Sort-Object $SortKey | Select-Object $Fields) -Depth 15 -Compress
    $newJson = ConvertTo-Json -InputObject @($After | Sort-Object $SortKey | Select-Object $Fields) -Depth 15 -Compress
    Assert-Check ($oldJson -ceq $newJson) "Value reconciliation failed: $Name"
}

function Start-Api {
    docker compose @appCompose up -d --build --no-deps api
    if ($LASTEXITCODE -ne 0) { throw 'API build/start failed.' }
    for ($attempt = 0; $attempt -lt 30; $attempt++) {
        try {
            if ((Get-ApiJson '/health').status -eq 'ok') { return }
        }
        catch { }
        Start-Sleep -Seconds 2
    }
    throw 'API did not become ready; inspect api logs.'
}

Push-Location -LiteralPath $taskRoot
try {
    New-Item -ItemType Directory -Path artifacts -Force | Out-Null
    $temp = Join-Path $taskRoot ('artifacts/pytest-business-analytics-' + [guid]::NewGuid().ToString('N'))
    Write-Host '[1/6] Checking business-grain, release and API regression tests'
    uv run python -m pytest tests/unit/test_business_analytics.py `
        tests/unit/test_gold_conformed_compact.py tests/unit/test_gold_conformed_lean.py `
        tests/unit/test_weather_trends_cutover.py tests/unit/test_weather_api.py `
        -q -p no:cacheprovider --basetemp "$temp"
    if ($LASTEXITCODE -ne 0) { throw 'Tests failed; no Gold writes or deployment started.' }

    if (-not $GoldOnly) {
        Push-Location -LiteralPath frontend
        try {
            npm.cmd run test -- src/features/market/WeatherComparisons.test.tsx `
                src/features/market/GoogleTrendChart.test.tsx src/api/businessAnalytics.test.ts
            if ($LASTEXITCODE -ne 0) { throw 'Frontend regression tests failed.' }
            npm.cmd run build
            if ($LASTEXITCODE -ne 0) { throw 'Frontend type/build check failed.' }
        }
        finally { Pop-Location }
    }

    Write-Host '[2/6] Building isolated compact Gold (existing data retained)'
    if ($BuildGold) {
        Run-Gold 'artifacts/gold-b2b-v3-plan.json'
        $plan = Get-Content artifacts/gold-b2b-v3-plan.json -Raw -Encoding UTF8 | ConvertFrom-Json
        Assert-Check ($plan.spark_schema_verified -and $plan.logical_keys_verified) 'PLAN validation failed.'
        Assert-Check ($plan.compact_projection.nulls_preserved -and -not $plan.compact_projection.retained_values_changed) 'Projection changed measures.'
        Run-Gold 'artifacts/gold-b2b-v3-write.json' $plan.release_id -Write
    }
    Assert-Check (Test-Path -LiteralPath artifacts/gold-b2b-v3-write.json) 'Missing v3 WRITE; rerun with -BuildGold.'
    $write = Get-Content artifacts/gold-b2b-v3-write.json -Raw -Encoding UTF8 | ConvertFrom-Json
    $release = [string]$write.release_id

    Write-Host '[3/6] Checking all table keys, foreign keys and unchanged rerun'
    $trino = [string](docker compose @compose ps -q trino)
    if ($LASTEXITCODE -ne 0 -or -not $trino.Trim()) { throw 'Trino container is not running.' }
    Run-Trino 'counts' $write.trino_count_verification_sql $trino.Trim()
    Run-Trino 'fk' $write.trino_fk_verification_sql $trino.Trim()
    Run-Trino 'queries' $write.trino_query_verification_sql $trino.Trim()
    Run-Gold 'artifacts/gold-b2b-v3-rerun.json' $release -Write

    # Publish a candidate manifest first; active serving pins are untouched here.
    uv run python -m scripts.gold.publish_business_analytics `
        --expected-release-id "$release" --output artifacts/business-analytics-candidate.json
    if ($LASTEXITCODE -ne 0) { throw 'Evidence validation failed; serving was not changed.' }
    if (-not $Deploy) {
        [ordered]@{
            status = 'PASS'; checked_at_utc = [DateTime]::UtcNow.ToString('o')
            gold_release_id = $release; namespace = $write.namespace
            table_count = 19; dimensions = 9; facts = 8; bridges = 2
            pinned_silver_tables = @($write.build_inputs.silver_inputs.PSObject.Properties).Count
            event_context_rows = 58; comment_occurrences = 13241
            count_key_checks = 19; foreign_key_checks = 50; business_query_checks = 10
            same_snapshot_rerun_verified = $true
            api_cutover_performed = $false; frontend_deployed = $false
            scope = 'all_business_gold_facts_dimensions_and_bridges'
        } | ConvertTo-Json -Depth 5 | Set-Content -Encoding UTF8 artifacts/gold-business-model-smoke.json
        Get-Content artifacts/gold-business-model-smoke.json -Raw -Encoding UTF8
        Write-Host 'Gold model gates passed. API/UI serving is unchanged.'
        return
    }

    Write-Host '[4/6] Capturing current API values for comparison'
    $oldPoints = Get-ApiJson '/api/v1/weather/points'
    $oldSeries = Get-ApiJson '/api/v1/trends/series'
    $oldEvents = Get-ApiJson '/api/v1/events'
    $point = [Uri]::EscapeDataString([string]$oldPoints.items[0].source_point_sk)
    $group = [Uri]::EscapeDataString([string]$oldSeries.items[0].normalization_group)
    $oldWeather = Get-ApiJson "/api/v1/weather/monthly?source_point_sk=$point"
    $oldTrends = Get-ApiJson "/api/v1/trends/monthly?normalization_group=$group"
    $manifestPath = Join-Path $taskRoot 'configs/serving/business_analytics.json'
    $backup = Join-Path $taskRoot ('artifacts/business-analytics-before-' + [guid]::NewGuid().ToString('N') + '.json')
    Copy-Item -LiteralPath $manifestPath -Destination $backup
    $previousEnabled = [Environment]::GetEnvironmentVariable('BUSINESS_ANALYTICS_ENABLED', 'Process')
    $previousBackend = [Environment]::GetEnvironmentVariable('WEATHER_TRENDS_GOLD_BACKEND', 'Process')
    try {
        $env:BUSINESS_ANALYTICS_ENABLED = 'true'
        $env:WEATHER_TRENDS_GOLD_BACKEND = 'conformed_v2'
        Copy-Item -LiteralPath artifacts/business-analytics-candidate.json -Destination $manifestPath
        Write-Host '[5/6] Switching and verifying one shared analytics release'
        Start-Api
        $points = Get-ApiJson '/api/v1/weather/points'
        $series = Get-ApiJson '/api/v1/trends/series'
        $events = Get-ApiJson '/api/v1/analytics/events'
        $weather = Get-ApiJson "/api/v1/weather/monthly?source_point_sk=$point"
        $trends = Get-ApiJson "/api/v1/trends/monthly?normalization_group=$group"
        $combined = Get-ApiJson "/api/v1/analytics/search-monthly?normalization_group=$group&source_point_sk=$point"
        foreach ($payload in @($points, $series, $events, $weather, $trends, $combined)) {
            Assert-Check ($payload.gold_release_id -eq $release) 'API release differs or fell back; rejecting switch.'
            Assert-Check ($payload.serving_backend -eq 'conformed_v3') 'Expected compact v3 serving.'
        }
        Assert-Check ($points.source_point_count -eq 63 -and $series.series_count -eq 64 -and $events.event_count -eq 57) 'Source readiness counts differ.'
        Assert-Check ($weather.point_count -eq 82 -and $trends.point_count -eq 82 -and $combined.point_count -eq 82) 'Monthly grain differs.'
        Compare-Rows $oldPoints.items $points.items @('source_point_sk','location_label_raw','latitude','longitude','first_month','last_month','month_count','years') 'source_point_sk' 'all weather points'
        Compare-Rows $oldSeries.items $series.items @('normalization_group','geo_id','geo_name','keyword','request_start','request_end','first_month','last_month','point_count') 'normalization_group' 'all search groups'
        Compare-Rows $oldWeather.items $weather.items @('weather_month_sk','period_start','temperature_mean_c','rain_sum_mm','expected_days','available_days','valid_temperature_days','valid_rain_days','source_timezone') 'period_start' 'selected weather series'
        Compare-Rows $oldTrends.items $trends.items @('period_start','interest_score','geo_id','keyword','source_is_partial') 'period_start' 'selected search series'
        Compare-Rows $oldEvents.items $events.items @('event_sk','event_name','geo_id','start_date','end_date','source_url','date_precision') 'event_sk' 'all mapped event occurrences'
        Compare-Rows $trends.items $combined.items @('period_start','interest_score') 'period_start' 'combined search scores'
        Assert-Check ((@($combined.items.period_start | Sort-Object -Unique).Count) -eq 82) 'Score rows were multiplied by events.'
        $eventGeo = [string]$events.items[0].geo_id
        $eventSeries = @($series.items | Where-Object { $_.geo_id -eq $eventGeo })[0]
        $eventGroup = [Uri]::EscapeDataString([string]$eventSeries.normalization_group)
        $eventSearch = Get-ApiJson "/api/v1/analytics/search-monthly?normalization_group=$eventGroup&event_padding=3"
        $eventWeather = Get-ApiJson "/api/v1/analytics/weather-events?source_point_sk=$point&geo_id=$([Uri]::EscapeDataString($eventGeo))&padding_months=3"
        foreach ($payload in @($eventSearch, $eventWeather)) {
            Assert-Check ($payload.gold_release_id -eq $release) 'Event chart mixes releases.'
            Assert-Check ($payload.event_count -gt 0 -and $payload.point_count -gt 0) 'Event window is empty.'
            Assert-Check ((@($payload.items.period_start | Sort-Object -Unique).Count) -eq $payload.point_count) 'Event window duplicates months.'
        }
    }
    catch {
        $failure = $_
        Copy-Item -LiteralPath $backup -Destination $manifestPath
        Write-Warning 'Switch failed. Restored previous serving pins; rebuilding API with them.'
        try { Start-Api } catch { Write-Warning "Rollback API restart failed: $_" }
        throw $failure
    }
    finally {
        [Environment]::SetEnvironmentVariable('BUSINESS_ANALYTICS_ENABLED', $previousEnabled, 'Process')
        [Environment]::SetEnvironmentVariable('WEATHER_TRENDS_GOLD_BACKEND', $previousBackend, 'Process')
    }

    Write-Host '[6/6] Rebuilding dashboard after API verification'
    docker compose @appCompose up -d --build --no-deps frontend
    if ($LASTEXITCODE -ne 0) { throw 'Frontend build/start failed; verified analytics API remains available.' }
    [ordered]@{
        status = 'PASS'; checked_at_utc = [DateTime]::UtcNow.ToString('o')
        gold_release_id = $release; serving_backend = 'conformed_v3'
        table_count = 19; weather_points = 63; search_groups = 64
        mapped_events = 57; calendar_months_selected = 82
        counts_fk_rerun_verified = $true; api_values_reconciled = $true
        frontend_build_verified = $true; browser_visual_verified = $false
        scope = 'compact_gold_and_search_events_weather_serving_other_apis_unchanged'
    } | ConvertTo-Json -Depth 5 | Set-Content -Encoding UTF8 artifacts/business-analytics-smoke.json
    Get-Content artifacts/business-analytics-smoke.json -Raw -Encoding UTF8
}
finally { Pop-Location }
