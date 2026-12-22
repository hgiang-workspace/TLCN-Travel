"""Choose a complete published Bronze import from Dagster, without static key lists."""

import json
from dataclasses import asdict, dataclass
from datetime import datetime

from .bronze_read import pin_bronze_objects


def materializations_before(asset_key, as_of, *, instance=None, current_run_id=None):
    """Read durable per-batch captures, including progress before a failed run."""
    from dagster import AssetKey, DagsterInstance

    if as_of.utcoffset() is None:
        raise ValueError("A timezone-aware cutoff is required")
    instance = instance or DagsterInstance.get()
    cursor = None
    while True:
        page = instance.fetch_materializations(AssetKey(asset_key), limit=100, cursor=cursor)
        for record in page.records:
            if record.timestamp <= as_of.timestamp() or record.run_id == current_run_id:
                yield record
        if not page.has_more:
            return
        cursor = page.cursor

SOURCES = {
    "mia": ("mia", "article_observation", ("bronze", "mia", "article_observation")),
    "blog": ("blog", "article_observation", ("bronze", "blog", "article_observation")),
    "tripadvisor": ("tripadvisor", "place", ("bronze_ingestion",)),
    "foody": ("foody", "restaurant", ("bronze_ingestion",)),
    "tiktok": ("tiktok_reviewed", "reviewed_video_snapshot", ("bronze_ingestion",)),
    "booking": ("booking", "property_observation", ("bronze_ingestion",)),
    "vexere": (
        "vexere_geography",
        "transport_offer",
        ("bronze", "vexere", "transport_offer"),
    ),
    "tourism_events": (
        "tourism_events",
        "event",
        ("bronze", "tourism_events", "event"),
    ),
}


@dataclass(frozen=True)
class BronzeSelection:
    keys: tuple[str, ...]
    expected_rows: int | None = None
    run_id: str | None = None
    pins: tuple[dict, ...] = ()


def metadata_value(value):
    if hasattr(value, "data"):
        return value.data
    return getattr(value, "value", value)


def selection_from_metadata(source, metadata, run_id=None):
    producer, kind, asset = SOURCES[source]
    if asset == ("bronze_ingestion",):
        summary = metadata_value(metadata.get("summary", {}))
        if summary.get("source") != producer or summary.get("state") != "VERIFIED":
            return None
        if summary.get("record_type") not in (None, kind):
            return None
        batches = summary.get("batches")
        if batches is None:
            if summary.get("batch_count", 1) != 1:
                raise ValueError("Bronze import is missing its complete batch group")
            batches = [summary]
        if not batches or len(batches) != summary.get("batch_count", len(batches)):
            raise ValueError("Incomplete Bronze batch group in Dagster metadata")
        keys = [b.get("manifest_key") for b in batches]
        expected_rows = summary.get("accepted_records")
        pins = [p for b in batches for p in b.get("object_pins", [])]
    else:
        status = metadata_value(metadata.get("status"))
        if status not in {"published", "already_published"}:
            return None
        keys = [metadata_value(metadata.get("manifest_key"))]
        expected_rows = metadata_value(metadata.get("dagster/row_count"))
        pins = metadata_value(metadata.get("input_pins", []))
    if (
        type(expected_rows) is not int
        or expected_rows <= 0
        or any(
            not isinstance(k, str)
            or not k.startswith(f"bronze/_manifests/{source}/")
            or not k.endswith(".json")
            for k in keys
        )
        or len(keys) != len(set(keys))
    ):
        raise ValueError("Invalid Bronze completion metadata")
    return BronzeSelection(tuple(sorted(keys)), expected_rows, run_id, tuple(pins))


def select_bronze(
    source,
    as_of,
    *,
    manifest_keys=(),
    bronze_run_id=None,
    instance=None,
    current_run_id=None,
):
    if source not in SOURCES or as_of.utcoffset() is None:
        raise ValueError("Supported source and timezone-aware cutoff are required")
    if manifest_keys and bronze_run_id:
        raise ValueError("Supply manifest keys OR bronze_run_id")
    explicit = tuple(sorted(manifest_keys))
    if explicit and (
        len(explicit) != len(set(explicit)) or any(not k for k in explicit)
    ):
        raise ValueError("Distinct nonempty manifest keys are required")
    if explicit and source != "booking":
        return BronzeSelection(explicit)
    from dagster import AssetKey, DagsterInstance

    instance = instance or DagsterInstance.get()
    asset_key = AssetKey(list(SOURCES[source][2]))
    cursor = None
    while True:
        page = instance.fetch_materializations(asset_key, limit=100, cursor=cursor)
        for record in page.records:
            if bronze_run_id and record.run_id != bronze_run_id:
                continue
            if record.timestamp > as_of.timestamp() and record.run_id != current_run_id:
                continue
            selected = selection_from_metadata(
                source, record.asset_materialization.metadata, record.run_id
            )
            if selected is None:
                continue
            if explicit and selected.keys != explicit:
                continue
            return selected
        if not page.has_more:
            break
        cursor = page.cursor
    if source == "booking" and explicit:
        raise ValueError(
            "Booking manifests must match a complete verified import group"
        )
    raise ValueError(
        f"No completed Bronze import for {source} at the cutoff; materialize its Bronze asset first"
    )


def open_selection(store, source, selected, as_of):
    kind = SOURCES[source][1]
    if not selected.keys or len(selected.keys) != len(set(selected.keys)):
        raise ValueError("Empty or duplicate Bronze selection")
    total = 0
    for key in selected.keys:
        if not key.startswith(f"bronze/_manifests/{source}/") or not key.endswith(
            ".json"
        ):
            raise ValueError("Bronze selection belongs to another source")
        raw = store.get(key)
        if raw is None:
            raise ValueError(f"Missing Bronze manifest: {key}")
        manifest = json.loads(raw)
        if (
            manifest.get("source_id") != source
            or manifest.get("record_type") != kind
            or manifest.get("status") != "success"
            or manifest.get("row_count", 0) <= 0
        ):
            raise ValueError(
                "Bronze manifest type/status differs from the selected source"
            )
        timestamp = datetime.fromisoformat(manifest["ingested_at"])
        if timestamp.utcoffset() is None or timestamp > as_of:
            raise ValueError(
                "Bronze manifest is newer than the cutoff or lacks a timezone"
            )
        total += manifest["row_count"]
    if selected.expected_rows is not None and total != selected.expected_rows:
        raise ValueError("Bronze row count differs from its completed import group")
    if source != "booking" and len(selected.keys) != 1:
        raise ValueError("Select one full Bronze snapshot for this source")
    pins = pin_bronze_objects(store, list(selected.keys))
    if selected.pins:
        expected = {p["manifest_key"]: p for p in selected.pins}
        if set(expected) != set(selected.keys):
            raise ValueError("Incomplete stored Bronze integrity pins")
        for pin in pins:
            actual = asdict(pin)
            if any(actual.get(k) != v for k, v in expected[pin.manifest_key].items()):
                raise ValueError(
                    "Bronze content no longer matches Dagster integrity pins"
                )
    return pins
