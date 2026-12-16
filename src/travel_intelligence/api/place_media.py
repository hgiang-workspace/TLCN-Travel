"""Local photos resolved by exact source identity, without changing lakehouse data."""

import json
import logging
import re
from collections import defaultdict
from pathlib import Path, PurePosixPath
from threading import Lock
from urllib.parse import urlsplit
from uuid import NAMESPACE_URL, uuid5

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/explore/media", tags=["place photos"])
PRIORITY = {"tripadvisor": 0, "booking": 1, "osm": 2}


def web_url(value):
    if isinstance(value, str):
        try:
            parsed = urlsplit(value)
            if parsed.scheme in {"http", "https"} and parsed.hostname:
                return value
        except ValueError:
            pass
    return None


def image_path(root, relative):
    if root is None or not isinstance(relative, str):
        return None
    try:
        raw = Path(relative)
        path = (root / raw).resolve(strict=True)
        if (
            raw.is_absolute()
            or not path.is_relative_to(root)
            or path.suffix.lower() not in {".jpg", ".jpeg"}
        ):
            return None
        if path.is_file():
            with path.open("rb") as stream:
                if stream.read(3) == b"\xff\xd8\xff":
                    return path
    except (OSError, ValueError, RuntimeError):
        pass
    return None


class PlaceMedia:
    def __init__(self, tripadvisor, booking_root=None, osm_root=None):
        self.tripadvisor = tripadvisor
        self.booking_root = Path(booking_root).resolve() if booking_root else None
        self.osm_root = Path(osm_root).resolve() if osm_root else None
        self._photos = defaultdict(list)
        self._files = {}
        self._booking_comments = set()
        self._ranking_lock = Lock()
        self._ranking_version = None
        self._ranking = ((), ())

    def _add(self, source, key, root, relative, record):
        photos = self._photos[(source, key)]
        path = image_path(root, relative)
        if path is None:
            logger.warning("Skipping missing or unsafe %s photo for %s", source, key)
            return
        image_key = record.get("image_key") or record.get("original_url") or str(path)
        if len(photos) >= 3 or any(p["image_key"] == image_key for p in photos):
            return
        image_id = uuid5(NAMESPACE_URL, source + "\0" + str(path.relative_to(root))).hex
        self._files[image_id] = (root, str(path.relative_to(root)))
        photos.append(
            {
                "image_id": image_id,
                "source": "google_maps" if source == "osm" else source,
                "source_url": web_url(record.get("source_url")),
                "author": record.get("author")
                if isinstance(record.get("author"), str)
                else None,
                "image_key": image_key,
            }
        )

    def load(self):
        self._photos.clear()
        self._files.clear()
        self._booking_comments.clear()
        self._ranking_version = None
        if self.booking_root is not None:
            records = []
            for file in sorted(self.booking_root.rglob("booking_comments.json")):
                if not file.resolve().is_relative_to(self.booking_root):
                    continue
                try:
                    rows = json.loads(file.read_text(encoding="utf-8-sig"))
                    if not isinstance(rows, list):
                        raise ValueError("Expected Booking array")
                    records.extend(r for r in rows if isinstance(r, dict))
                except (OSError, ValueError, UnicodeError):
                    logger.warning("Booking photo metadata unavailable: %s", file)
            # A hotel can have observations in several province exports.
            for record in sorted(
                records, key=lambda r: str(r.get("scraped_at", "")), reverse=True
            ):
                key = web_url(record.get("canonical_url"))
                if key is None:
                    continue
                if any(
                    isinstance(review, dict)
                    and isinstance(review.get("detail_review"), str)
                    and review["detail_review"].strip()
                    for review in record.get("reviews") or []
                ):
                    self._booking_comments.add(key)
                for photo in record.get("images") or []:
                    if not isinstance(photo, dict):
                        continue
                    try:
                        relative = PurePosixPath(
                            photo.get("local_path", "")
                        ).relative_to("data/raw/booking")
                    except (TypeError, ValueError):
                        continue
                    parts = relative.parts
                    if not (
                        len(parts) >= 2
                        and parts[0] == "images"
                        or len(parts) >= 4
                        and parts[0] == "by_province"
                        and parts[2] == "images"
                    ):
                        continue
                    self._add(
                        "booking",
                        key,
                        self.booking_root,
                        str(relative),
                        {**photo, "source_url": key},
                    )
        if self.osm_root is not None:
            try:
                with (self.osm_root / "metadata.jsonl").open(
                    encoding="utf-8"
                ) as stream:
                    for line in stream:
                        try:
                            record = json.loads(line)
                            match = re.fullmatch(
                                r"(node|way|relation)_([1-9]\d*)",
                                record.get("place_id", ""),
                            )
                            if match and Path(record.get("local_path", "")).parts[
                                :1
                            ] == ("images",):
                                self._add(
                                    "osm",
                                    ":".join(match.groups()),
                                    self.osm_root,
                                    record["local_path"],
                                    record,
                                )
                        except (ValueError, TypeError, AttributeError):
                            logger.warning("Skipping invalid OSM photo metadata line")
            except (OSError, UnicodeError):
                logger.warning("OSM photo metadata unavailable")
        logger.info(
            "Local photos indexed: %d Booking/Google Maps files", len(self._files)
        )

    def file(self, image_id):
        record = self._files.get(image_id)
        return image_path(*record) if record else None

    def ranking(self, version, load_sources):
        with self._ranking_lock:
            if self._ranking_version != version:
                photo_sources = {key for key, photos in self._photos.items() if photos}
                photo_sources.update(
                    ("tripadvisor", url) for url in self.tripadvisor.photo_source_urls()
                )
                with_photos, with_comments = set(), set()
                for row in load_sources():
                    source = row["source"]
                    identity = (
                        row.get("source_url")
                        if source in {"tripadvisor", "booking"}
                        else row["source_key"]
                    )
                    if (source, identity) in photo_sources:
                        with_photos.add(row["place_id"])
                    if (
                        row.get("has_comments")
                        or source == "booking"
                        and identity in self._booking_comments
                    ):
                        with_comments.add(row["place_id"])
                self._ranking = (
                    tuple(sorted(with_photos)),
                    tuple(sorted(with_comments)),
                )
                self._ranking_version = version
            return self._ranking

    def photos(self, request, records):
        result, seen = [], set()
        for record in sorted(
            records, key=lambda r: (PRIORITY.get(r["source"], 99), r["source_key"])
        ):
            source, key = record["source"], record["source_key"]
            if source == "tripadvisor":
                candidates = [
                    {
                        "image_id": iid,
                        "source": source,
                        "source_url": web_url(record.get("source_url")),
                        "author": None,
                        "url": str(request.url_for("tripadvisor_image", image_id=iid)),
                    }
                    for iid in self.tripadvisor.source_image_ids(
                        record.get("source_url")
                    )
                ]
            else:
                identity = record.get("source_url") if source == "booking" else key
                candidates = [
                    {
                        **{k: v for k, v in photo.items() if k != "image_key"},
                        "url": str(
                            request.url_for("place_image", image_id=photo["image_id"])
                        ),
                    }
                    for photo in self._photos.get((source, identity), [])
                    if self.file(photo["image_id"])
                ]
            for photo in candidates:
                token = (photo["source"], photo["image_id"])
                if token not in seen:
                    seen.add(token)
                    result.append(photo)
                    if len(result) == 3:
                        return result
        return result


@router.get("/{image_id}", name="place_image", response_class=FileResponse)
def place_image(image_id: str, request: Request):
    path = request.app.state.place_media.file(image_id)
    if path is None:
        raise HTTPException(404, "Place photo is unavailable")
    return FileResponse(
        path,
        media_type="image/jpeg",
        headers={
            "Cache-Control": "public, max-age=3600",
            "X-Content-Type-Options": "nosniff",
        },
    )
