"""Read transport observations from legacy Gold or a pinned current Silver snapshot."""

import json

from fastapi import APIRouter, HTTPException, Request

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.config import current_release
from travel_intelligence.gold.dashboard_current import api_projection, target

router = APIRouter(
    prefix="/api/v1/transport",
    tags=["transport"],
)

BUILD_ID = "sha256:30c8a07d21c1c61d962943e4315749d35b95d32f76e16a7acb40551886703442"
SNAPSHOT_ID = 8565874322906625508


def silver_dashboard(database):
    refs = database.fetch_all(
        'SELECT snapshot_id FROM travel.silver_v2."vexere_transport$refs" '
        "WHERE name='main'"
    )
    if len(refs) != 1 or type(refs[0]["snapshot_id"]) is not int:
        raise GoldReadinessError("Transport Silver snapshot is unavailable")
    snapshot = refs[0]["snapshot_id"]
    metadata = database.fetch_all(
        "SELECT summary['silver.input-version'] AS input_version, "
        "summary['transport.screening-methods'] AS screening_methods "
        'FROM travel.silver_v2."vexere_transport$snapshots" WHERE snapshot_id = ?',
        [snapshot],
    )
    if len(metadata) != 1 or not metadata[0]["input_version"]:
        raise GoldReadinessError("Transport Silver has no committed input version")
    try:
        methods = json.loads(metadata[0]["screening_methods"])
        method_values = [methods[mode] for mode in ("bus", "train", "flight")]
        if not all(isinstance(value, str) and value for value in method_values):
            raise ValueError("Invalid screening methods")
    except (KeyError, TypeError, ValueError) as exc:
        raise GoldReadinessError(
            "Transport Silver screening metadata is unavailable"
        ) from exc
    items = database.fetch_all(
        """
        SELECT offer_sk, requested_origin, requested_destination,
               pickup_raw, dropoff_raw,
               transport_type, operator_name, departure_date, collected_at_utc,
               price_vnd, duration_min, source_url,
               element_at(map(ARRAY['bus', 'train', 'flight'], ARRAY[?, ?, ?]),
                          transport_type)
                   AS route_screening_method,
               origin_province_id, origin_destination_id,
               destination_province_id, destination_destination_id
        FROM travel.silver_v2.vexere_transport FOR VERSION AS OF ?
        WHERE route_screening_status = 'accepted' AND cardinality(quality_codes) = 0
          AND price_vnd > 0 AND duration_min > 0
          AND requested_origin = 'Hồ Chí Minh'
          AND requested_destination IS NOT NULL AND trim(requested_destination) <> ''
          AND operator_name IS NOT NULL AND trim(operator_name) <> ''
          AND departure_date IS NOT NULL
          AND transport_type IN ('bus', 'train', 'flight')
        ORDER BY requested_destination, price_vnd, offer_sk
        """,
        [*method_values, snapshot],
    )
    return {
        "items": items,
        "record_count": len(items),
        "source": "vexere",
        "screening_scope": "automated_stop_text_only",
        "count_unit": "observed_record_not_unique_trip",
        "data_layer": "silver_v2",
        "data_version": metadata[0]["input_version"],
        "silver_snapshot_id": str(snapshot),
        "gold_build_id": None,
        "gold_snapshot_id": None,
    }


@router.get("/dashboard")
def get_dashboard(request: Request):
    release = current_release(request, "transport")
    if release is not None:
        try:
            items = request.app.state.database.fetch_all(
                f"SELECT {api_projection('transport', release['inputs'])} "
                f"FROM {target('transport')} FOR VERSION AS OF ? "
                "ORDER BY requested_destination, price_vnd, offer_sk",
                [release["snapshot_id"]],
            )
        except GoldReadinessError as exc:
            raise HTTPException(503, "Transport current fact is unavailable") from exc
        return {
            "items": items, "record_count": len(items), "source": "vexere",
            "screening_scope": "automated_stop_text_only",
            "count_unit": "observed_record_not_unique_trip", "data_layer": "gold_v2",
            "data_version": release["input_version"],
            "gold_build_id": release["input_version"],
            "gold_snapshot_id": str(release["snapshot_id"]),
            "silver_snapshot_id": str(release["inputs"]["snapshots"]["travel.silver_v2.vexere_transport"]),
        }
    settings = getattr(request.app.state, "settings", None)
    if getattr(settings, "transport_data_source", "gold") == "silver":
        try:
            return silver_dashboard(request.app.state.database)
        except GoldReadinessError as exc:
            raise HTTPException(
                status_code=503, detail="Transport Silver is unavailable"
            ) from exc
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
