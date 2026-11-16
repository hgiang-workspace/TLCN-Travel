"""Small deterministic hashing helpers shared by active pipelines."""

from __future__ import annotations

import hashlib
import json
from typing import Any


def canonical_json(value: Any) -> bytes:
    """Serialize a value deterministically for content identity."""
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def sha256_fingerprint(value: Any) -> str:
    """Return the canonical SHA-256 fingerprint for a JSON-compatible value."""
    return "sha256:" + hashlib.sha256(canonical_json(value)).hexdigest()
