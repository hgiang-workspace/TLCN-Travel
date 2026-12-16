"""Read tourism events from the verified Gold snapshot."""

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from travel_intelligence.api.config import dashboard_gold_pin, rewrite_dashboard_sql
from travel_intelligence.api.database import GoldReadinessError

router = APIRouter(prefix="/api/v1/events", tags=["events"])

@router.get("")
def events(
    request: Request,
    geo_id: Annotated[
        str | None, Query(min_length=1, max_length=160)
    ] = None,
):
    snapshot, build = dashboard_gold_pin("EVENTS", request)
    sql = """
        SELECT event_sk, geo_id, event_name, event_type_raw,
               description, province_raw, location_raw,
               start_date, end_date, start_month, end_month,
               date_precision, source, source_url
        FROM travel.gold_v2.fact_tourism_event
        FOR VERSION AS OF ?
        WHERE gold_build_id = ?
    """
    parameters = [snapshot, build]

    if geo_id is not None:
        sql += " AND geo_id = ?"
        parameters.append(geo_id)

    sql += " ORDER BY start_date, event_name, event_sk"

    try:
        items = request.app.state.database.fetch_all(rewrite_dashboard_sql(request, "events", sql), parameters)
    except GoldReadinessError as exc:
        raise HTTPException(
            status_code=503,
            detail="Events Gold is unavailable",
        ) from exc

    return {
        "items": items,
        "event_count": len(items),
        "geo_id": geo_id,
        "gold_build_id": build,
        "gold_snapshot_id": str(snapshot),
        "date_scope": "source_reported_dates_precision_unverified",
    }
