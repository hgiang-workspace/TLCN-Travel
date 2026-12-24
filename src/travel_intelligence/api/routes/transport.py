"""Read transport observations from a pinned Gold release."""

from fastapi import APIRouter, HTTPException, Request

from travel_intelligence.api.database import GoldReadinessError

router = APIRouter(
    prefix="/api/v1/transport",
    tags=["transport"],
)

BUILD_ID = "sha256:47945fdbb965e947e9bf04b928a735d3345fff04a0a3a06c628847140ffe3471"
SNAPSHOT_ID = 4840905165530447545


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
        charts = getattr(request.app.state, "five_fact_charts", None)
        items = (
            charts.transport()
            if charts
            else request.app.state.database.fetch_all(
                sql,
                [SNAPSHOT_ID, BUILD_ID],
            )
        )
        references = charts.reference_fares() if charts else []
    except GoldReadinessError as exc:
        raise HTTPException(
            status_code=503,
            detail="Transport Gold is unavailable",
        ) from exc

    return {
        "items": items,
        "reference_fares": references,
        "reference_count": len(references),
        "transport_reference": charts.manifest.get("transport_reference")
        if charts
        else None,
        "record_count": len(items),
        "gold_build_id": BUILD_ID,
        "gold_snapshot_id": SNAPSHOT_ID,
        "source": "vexere",
        "screening_scope": "automated_stop_text_only",
        "count_unit": "observed_record_not_unique_trip",
        **(charts.metadata("fact_transport_offer_snapshot") if charts else {}),
    }
