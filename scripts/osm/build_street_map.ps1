# Run the shared builder from Windows or use it directly on Fedora.
param([string]$Pbf = "data/raw/vietnam-261213.osm.pbf")
$ErrorActionPreference = "Stop"
$root = Split-Path (Split-Path $PSScriptRoot -Parent) -Parent
$python = Join-Path $root ".venv/Scripts/python.exe"
if (!(Test-Path $python)) { $python = "python" }
& $python (Join-Path $PSScriptRoot "build_street_map.py") --pbf $Pbf
if ($LASTEXITCODE -ne 0) { throw "Street map build failed" }
