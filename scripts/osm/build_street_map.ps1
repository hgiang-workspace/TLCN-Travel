# Run from the repository root. The existing basemap stays in place on failure.
$ErrorActionPreference = "Stop"
$image = "ghcr.io/systemed/tilemaker@sha256:72e66108ed6e272c6373364d398fd28d5ff150fb8e88dac5882c2d97c91bfff3"
$root = (Get-Location).Path
$archive = "data/processed/osm/vietnam.pmtiles"
$target = "frontend/public/maps/vietnam.pmtiles"
if (Test-Path $target) { throw "Archive already installed: $target" }
if (!(Test-Path $archive)) {
    if (!(Test-Path "data/raw/osm/vietnam-261213.osm.pbf")) { throw "Missing OSM extract" }
    New-Item -ItemType Directory -Force data/processed/osm | Out-Null
    if (Test-Path "data/processed/osm/build.pmtiles") { throw "Check previous build.pmtiles first" }
    docker run --rm --network none --memory 3500m `
        --mount "type=bind,source=$root\data\raw\osm,target=/input,readonly" `
        --mount "type=bind,source=$root\data\processed\osm,target=/output" `
        --entrypoint /usr/src/app/tilemaker $image `
        --input /input/vietnam-261213.osm.pbf --output /output/build.pmtiles --threads 3 --shard-stores --quiet
    if ($LASTEXITCODE -ne 0) { throw "Tilemaker failed" }
    Rename-Item -LiteralPath data/processed/osm/build.pmtiles -NewName vietnam.pmtiles
}
Copy-Item -LiteralPath $archive -Destination $target
