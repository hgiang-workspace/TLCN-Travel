"""Read tourism events from the verified Gold snapshot."""

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from travel_intelligence.api.database import GoldReadinessError

router = APIRouter(prefix="/api/v1/events", tags=["events"])

BUILD_ID = (
    "sha256:40420b0add49493384d1f6dc7e3b2db829a0d8d8f3deb67a3b23b65fb2ff7e46"
)
SNAPSHOT_ID = 445618115156160779


@router.get("")
def events(
    request: Request,
    geo_id: Annotated[
        str | None, Query(min_length=1, max_length=160)
    ] = None,
):
    sql = """
        SELECT event_sk, geo_id, event_name, event_type_raw,
               description, province_raw, location_raw,
               start_date, end_date, start_month, end_month,
               date_precision, source, source_url
        FROM travel.gold_v2.fact_tourism_event
        FOR VERSION AS OF ?
        WHERE gold_build_id = ?
    """
    parameters = [SNAPSHOT_ID, BUILD_ID]

    if geo_id is not None:
        sql += " AND geo_id = ?"
        parameters.append(geo_id)

    sql += " ORDER BY start_date, event_name, event_sk"

    try:
        items = request.app.state.database.fetch_all(sql, parameters)
    except GoldReadinessError as exc:
        raise HTTPException(
            status_code=503,
            detail="Events Gold is unavailable",
        ) from exc

    return {
        "items": items,
        "event_count": len(items),
        "geo_id": geo_id,
        "gold_build_id": BUILD_ID,
        "gold_snapshot_id": str(SNAPSHOT_ID),
        "date_scope": "source_reported_dates_precision_unverified",
    }