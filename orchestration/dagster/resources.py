"""Read-only current Iceberg metadata and existing Bronze/Qdrant observations."""

import os
import re
from datetime import datetime, timezone
from pathlib import Path

import dagster as dg
from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.qdrant.generation import GenerationStore
from travel_intelligence.qdrant.indexing import local_model_fingerprint
from travel_intelligence.qdrant.provisioning import (
    build_http_client,
    load_provisioning_configs,
)

ICEBERG_SCHEMAS = ("silver_v2", "gold_v2")


def table_identity(schema: str, table: str) -> tuple[str, str]:
    if schema not in ICEBERG_SCHEMAS or not re.fullmatch(r"[a-z][a-z0-9_]*", table):
        raise ValueError("unsupported Iceberg table identifier")
    return schema, table


class GetOnlyObjectStore:
    """Only the existing reader's get protocol is exposed."""

    def __init__(self, client, bucket):
        self.client, self.bucket = client, bucket

    def get(self, key):
        response = self.client.get_object(self.bucket, key)
        try:
            return response.read()
        finally:
            response.close()
            response.release_conn()


def result(status, scope, **metadata):
    return {"outcome": status, "verification_scope": scope, **metadata}


class ObservationResource(dg.ConfigurableResource):
    """Paths/env select actual inputs. No production IDs or model loads."""

    def discover_tables(self) -> tuple[tuple[str, str], ...]:
        """Current physical tables, never a curated list or build registry.

        A discovery failure propagates to code-location load: do not publish an
        apparently complete but silently empty catalog. Existing observations
        remain in Dagster event storage until connectivity is restored/reloaded.
        """
        rows = TrinoDatabase(ApiSettings.from_env()).fetch_all(
            "SELECT table_schema, table_name FROM travel.information_schema.tables "
            "WHERE table_schema IN ('silver_v2', 'gold_v2') "
            "AND table_type = 'BASE TABLE' ORDER BY table_schema, table_name"
        )
        identities = [table_identity(r["table_schema"], r["table_name"]) for r in rows]
        if len(set(identities)) != len(identities):
            raise ValueError("duplicate physical table in catalog response")
        return tuple(sorted(identities))

    def iceberg_table(self, schema: str, table: str) -> dict:
        """Read schema and data-file counts; never scan business rows.

        Data-file row counts are exact only when no delete files exist and all
        file counts are present. Otherwise leave row_count NULL/UNKNOWN.
        Independent metadata reads are observations, not a consistent build.
        """
        table_identity(schema, table)
        observed = {
            "catalog": "travel",
            "schema": schema,
            "table_name": table,
            "observed_at_utc": datetime.now(timezone.utc).isoformat(),
            "column_schema": [],
            "row_count": None,
            "row_count_status": "UNKNOWN",
        }
        db = TrinoDatabase(ApiSettings.from_env())
        try:
            columns = db.fetch_all(
                "SELECT column_name, data_type, is_nullable, ordinal_position "
                "FROM travel.information_schema.columns "
                "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
                (schema, table),
            )
            if not columns:
                return result("UNKNOWN", "Table schema unavailable", **observed)
            observed["column_schema"] = columns
        except Exception as exc:
            return result(
                "UNKNOWN",
                "Table schema unavailable",
                error_type=type(exc).__name__,
                **observed,
            )
        try:
            counts = db.fetch_all(
                "SELECT coalesce(sum(CASE WHEN content = 0 THEN record_count "
                "ELSE 0 END), 0) AS row_count, "
                "count_if(content <> 0) AS delete_files, "
                "count_if(record_count IS NULL) AS missing_counts "
                f'FROM travel.{schema}."{table}$files"'
            )[0]
            if counts["delete_files"] == 0 and counts["missing_counts"] == 0:
                observed["row_count"] = int(counts["row_count"])
                observed["row_count_status"] = "PASS"
            else:
                observed["row_count_reason"] = "Delete files or missing file counts"
        except Exception as exc:
            observed["row_count_reason"] = "File metadata unavailable"
            observed["error_type"] = type(exc).__name__
        return result(
            "PASS" if observed["row_count_status"] == "PASS" else "UNKNOWN",
            "Current schema and Iceberg file metadata only; no build verification",
            **observed,
        )

    def qdrant(self):
        path, model = (
            os.getenv("QDRANT_GENERATION_STATE"),
            os.getenv("MINILM_MODEL_PATH"),
        )
        if not path or not Path(path).is_file():
            return result("UNKNOWN", "No existing Qdrant state configured")
        config, _, fp = load_provisioning_configs()
        store = GenerationStore(path)
        state = store.load()
        if state.get("active") is None:
            return result(
                "UNKNOWN",
                "No ACTIVE generation",
                generation_count=len(state["generations"]),
            )
        generation, record = store.active(fp, config["collections"])
        artifact = local_model_fingerprint(model) if model else None
        if artifact:
            store.search_context(fp, config["collections"], model_fingerprint=artifact)
        client = build_http_client(config)
        client.health()
        collections = {}
        for role, name in config["collections"].items():
            info = client.collection(name)
            if info is None:
                raise ValueError("configured collection missing")
            count = client._request(
                "POST",
                f"/collections/{name}/points/count",
                {
                    "exact": True,
                    "filter": {
                        "must": [
                            {"key": "index_generation", "match": {"value": generation}}
                        ]
                    },
                },
            )["result"]["count"]
            if count != record["verification"][role]["actual"]:
                raise ValueError("generation count differs from verified state")
            collections[role] = {
                "collection": name,
                "status": info["status"],
                "total_points_including_legacy": info["points_count"],
                "active_points": count,
            }
        return result(
            "PASS" if artifact else "UNKNOWN",
            "ACTIVE contract, persisted verification and live generation counts only",
            generation=generation,
            identity=record["identity"],
            collections=collections,
            model_fingerprint=artifact,
            full_point_payload_vector_reconcile="NOT VERIFIED",
        )
