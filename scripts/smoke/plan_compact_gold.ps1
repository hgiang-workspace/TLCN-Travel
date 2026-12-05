param()

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$taskRoot = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
Push-Location -LiteralPath $taskRoot
try {
    New-Item -ItemType Directory -Path artifacts -Force | Out-Null
    $compactTestTemp = Join-Path $taskRoot (
        'artifacts/pytest-gold-b2b-v3-' + [guid]::NewGuid().ToString('N')
    )
    uv run python -m pytest `
        tests/unit/test_gold_conformed_compact.py `
        tests/unit/test_gold_conformed_lean.py `
        -q -p no:cacheprovider --basetemp "$compactTestTemp"
    if ($LASTEXITCODE -ne 0) { throw 'Compact tests failed; PLAN was not started.' }

    docker compose --env-file .env `
        -f infra/compose/compose.lakehouse.yaml `
        exec -T -w /workspace spark `
        python3.11 -m scripts.gold.build_conformed_compact |
        Set-Content -Encoding UTF8 artifacts/gold-b2b-v3-plan.json
    if ($LASTEXITCODE -ne 0) { throw 'Compact Spark PLAN failed.' }

    $plan = Get-Content artifacts/gold-b2b-v3-plan.json -Raw -Encoding UTF8 |
        ConvertFrom-Json
    $plan | Select-Object mode, namespace, release_id, spark_schema_verified, `
        logical_keys_verified | Format-List
    $plan.table_counts | Format-List
    $plan.compact_projection | Format-List
}
finally {
    Pop-Location
}
