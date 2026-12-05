# Owner-run V5 model check. Does not switch any API or frontend release.
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$taskRoot = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$compose = @('--env-file', '.env', '-f', 'infra/compose/compose.lakehouse.yaml')
$utf8 = New-Object System.Text.UTF8Encoding($false)

function Run-Gold([string]$Output, [string]$Expected = '', [switch]$Write) {
    $arguments = @('exec', '-T', '-w', '/workspace', 'spark', 'python3.11',
        '-m', 'scripts.gold.build_conformed_simple')
    if ($Write) { $arguments += @('--expected-release-id', $Expected, '--execute-writes') }
    docker compose @compose @arguments | Set-Content -Encoding UTF8 $Output
    if ($LASTEXITCODE -ne 0) { throw "V5 failed: $Output. Serving was not changed." }
}

function Run-Trino([string]$Name, [string]$Sql, [string]$Container) {
    $file = "gold-b2b-v5-$Name.sql"
    if ([string]::IsNullOrWhiteSpace($Sql)) { throw "Missing SQL: $Name" }
    [IO.File]::WriteAllText((Join-Path $taskRoot "artifacts/$file"), $Sql, $utf8)
    docker cp "artifacts/$file" "${Container}:/tmp/$file"
    if ($LASTEXITCODE -ne 0) { throw "SQL copy failed: $Name" }
    docker exec $Container trino --output-format CSV_HEADER --file "/tmp/$file" |
        Set-Content -Encoding UTF8 "artifacts/gold-b2b-v5-$Name.csv"
    if ($LASTEXITCODE -ne 0) { throw "Trino failed: $Name" }
}

Push-Location -LiteralPath $taskRoot
try {
    New-Item -ItemType Directory -Path artifacts -Force | Out-Null
    Write-Host '[1/5] Testing V5 identities, retained values and evidence gates'
    $testTemp = Join-Path $taskRoot ('artifacts/pytest-gold-v5-' + [guid]::NewGuid().ToString('N'))
    uv run python -m pytest tests/unit/test_gold_conformed_simple.py `
        -q -p no:cacheprovider --basetemp "$testTemp"
    if ($LASTEXITCODE -ne 0) { throw 'Tests failed. No Gold writes started.' }

    Write-Host '[2/5] Planning isolated V5 from acknowledged V4 snapshots'
    Run-Gold 'artifacts/gold-b2b-v5-plan.json'
    $plan = Get-Content artifacts/gold-b2b-v5-plan.json -Raw -Encoding UTF8 | ConvertFrom-Json
    if (-not ($plan.spark_schema_verified -and $plan.logical_keys_verified -and
            $plan.inline_projection.nulls_preserved -and
            -not $plan.inline_projection.retained_values_changed)) {
        throw 'V5 PLAN did not pass projection checks.'
    }
    Write-Host '[3/5] Writing the 16 V5 tables'
    Run-Gold 'artifacts/gold-b2b-v5-write.json' $plan.release_id -Write
    $write = Get-Content artifacts/gold-b2b-v5-write.json -Raw -Encoding UTF8 | ConvertFrom-Json

    Write-Host '[4/5] Checking table keys, FKs, native identities and query grains'
    $trino = [string](docker compose @compose ps -q trino)
    if ($LASTEXITCODE -ne 0 -or -not $trino.Trim()) { throw 'Trino is not running.' }
    Run-Trino 'counts' $write.trino_count_verification_sql $trino.Trim()
    Run-Trino 'fk' $write.trino_fk_verification_sql $trino.Trim()
    Run-Trino 'native' $write.trino_native_reference_sql $trino.Trim()
    Run-Trino 'queries' $write.trino_query_verification_sql $trino.Trim()

    Write-Host '[5/5] Checking unchanged rerun and validating owner evidence'
    Run-Gold 'artifacts/gold-b2b-v5-rerun.json' $plan.release_id -Write
    uv run python -m scripts.gold.verify_simple_evidence |
        Set-Content -Encoding UTF8 artifacts/gold-b2b-v5-smoke.json
    if ($LASTEXITCODE -ne 0) { throw 'V5 evidence gate failed. Serving was not changed.' }
    Get-Content artifacts/gold-b2b-v5-smoke.json -Raw -Encoding UTF8
    Write-Host 'V5 Gold checks passed. The active V3 API/UI release is unchanged.'
}
finally { Pop-Location }
