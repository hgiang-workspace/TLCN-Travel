"""Read transport observations from a pinned Gold release."""

from fastapi import APIRouter, HTTPException, Request

from travel_intelligence.api.database import GoldReadinessError

router = APIRouter(
    prefix="/api/v1/transport",
    tags=["transport"],
)

BUILD_ID = (
    "sha256:30c8a07d21c1c61d962943e4315749d35"
    "b95d32f76e16a7acb40551886703442"
)
SNAPSHOT_ID = 8565874322906625508


@router.get("/dashboard")
def get_dashboard(request: Request):
    sql = """
        SELECT
            offer_sk,
            requested_origin,
            requested_destination,
            pickup_raw,
            dropoff_raw,
            transport_type,
            operator_name,
            departure_date,
            collected_at_utc,
            price_vnd,
            duration_min,
            source_url,
            route_screening_method
        FROM travel.gold_v2.fact_transport_offer
        FOR VERSION AS OF ?
        WHERE gold_build_id = ?
        ORDER BY requested_destination, price_vnd, offer_sk
    """

    try:
        items = request.app.state.database.fetch_all(
            sql,
            [SNAPSHOT_ID, BUILD_ID],
        )
    except GoldReadinessError as exc:
        raise HTTPException(
            status_code=503,
            detail="Transport Gold is unavailable",
        ) from exc

    return {
        "items": items,
        "record_count": len(items),
        "gold_build_id": BUILD_ID,
        "gold_snapshot_id": SNAPSHOT_ID,
        "source": "vexere",
        "screening_scope": "automated_stop_text_only",
        "count_unit": "observed_record_not_unique_trip",
    }
