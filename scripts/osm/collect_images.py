"""Collect permitted OSM attraction images and retain Maps result names."""

import sys
from pathlib import Path

if __name__ == "__main__" and not __package__:
    sys.path[0] = str(Path(__file__).resolve().parents[2])

from travel_intelligence.ingestion.osm_images import main

if __name__ == "__main__":
    if "--all" in sys.argv or "--retry-failed" in sys.argv:
        from travel_intelligence.ingestion.osm_maps_images import main
    raise SystemExit(main())
