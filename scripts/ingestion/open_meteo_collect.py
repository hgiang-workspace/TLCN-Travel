"""Validate a weather request PLAN; capture only with --execute-crawl."""

import argparse
import json
import logging
from pathlib import Path

from travel_intelligence.ingestion.open_meteo_capture import (
    capture,
    inspect_resume,
    validate_plan,
)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--plan-report", type=Path,
        default=Path("artifacts/open-meteo-request-plan.json"),
    )
    parser.add_argument("--expected-plan-id", required=True)
    parser.add_argument("--execute-crawl", action="store_true")
    parser.add_argument(
        "--output-root", type=Path, default=Path("ingestion/weather_archive/raw"),
    )
    parser.add_argument("--timeout", type=float, default=60)
    parser.add_argument("--resume-run", type=Path)
    parser.add_argument("--min-interval-seconds", type=float, default=60)
    parser.add_argument("--max-rate-retries", type=int, default=2)
    parser.add_argument("--max-retry-wait-seconds", type=float, default=120)
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s",
    )
    if args.execute_crawl:
        result = capture(
            args.plan_report, args.expected_plan_id, args.output_root,
            timeout=args.timeout, resume_run=args.resume_run,
            min_interval=args.min_interval_seconds,
            max_rate_retries=args.max_rate_retries,
            max_retry_wait=args.max_retry_wait_seconds,
        )
    else:
        plan = json.loads(args.plan_report.read_text(encoding="utf-8-sig"))
        validate_plan(plan, args.expected_plan_id)
        recovered, cooldown = inspect_resume(
            args.resume_run, plan, args.expected_plan_id,
        ) if args.resume_run is not None else ({}, 0)
        result = {
            "mode": "PLAN", "network_authorized": False,
            "writes_authorized": False, "plan_id": plan["plan_id"],
            "request_count": plan["request_count"],
            "reused_count": len(recovered),
            "pending_count": plan["request_count"] - len(recovered),
            "provider_cooldown_seconds": cooldown,
            "min_interval_seconds": args.min_interval_seconds,
        }
    print(json.dumps(result, ensure_ascii=True, indent=2))
    if args.execute_crawl and not result["complete"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
