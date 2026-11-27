"""Read-only Bronze PLAN for monthly Google Trends CSVs."""

import argparse
import json
from pathlib import Path

from travel_intelligence.ingestion.google_trends import (
    adapt_google_trends_verified as adapt_google_trends,
)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input-dir", type=Path, default=Path("ingestion/google_trend/raw")
    )
    args = parser.parse_args()
    result = adapt_google_trends(args.input_dir)
    print(
        json.dumps(
            {
                "mode": "PLAN",
                "writes_authorized": False,
                "batch_id": result.batch_id,
                "input_sha256": result.input_sha256,
                "source_id": result.source_id,
                "record_type": result.record_type,
                "file_count": len(result.files),
                "row_count": result.accepted_records,
                "series_count": len(result.series),
                "open_period_rows": result.open_period_rows,
                "closed_period_rows": result.accepted_records - result.open_period_rows,
                "source_uri_verified": False,
                "request_context_verified": True,
                "request_verification_basis": "csv_and_filename_query_hash_match",
                "cross_series_comparison_authorized": False,
                "ready_for_dashboard": False,
                "note": (
                    "Query metadata matches CSV hashes and filename query hashes. "
                    "Single-keyword normalization; cross-keyword comparison disabled. "
                    "Source partial flags were not preserved. "
                    "This does not independently verify Google's response."
                ),
                "series": result.series,
                "input_files": result.files,
            },
            ensure_ascii=True,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
