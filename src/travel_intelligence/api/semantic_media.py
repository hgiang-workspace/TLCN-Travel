"""Read-only TripAdvisor photos matched to exact source payloads."""

from __future__ import annotations

import hashlib
import json
import logging
from pathlib import Path, PurePosixPath

import rfc8785
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse

router = APIRouter(prefix="/api/v1/media/tripadvisor", tags=["place photos"])


class TripAdvisorMedia:
    def __init__(self, root: str | None):
        self.root = Path(root).resolve() if root else None
        self._images: dict[str, Path] = {}
        self._records: dict[tuple[str, str], tuple[str, ...]] = {}
        self._sources: dict[str, tuple[str, ...]] = {}

    def _image_path(self, local_path: object) -> Path | None:
        if self.root is None or not isinstance(local_path, str):
            return None
        prefix = PurePosixPath("data/raw/tripadvisor/images")
        try:
            relative = PurePosixPath(local_path).relative_to(prefix)
            image_root = (self.root / "images").resolve()
            path = (image_root / relative).resolve(strict=True)
            if path.is_relative_to(image_root) and path.suffix.lower() == ".jpg" and path.is_file():
                return path
        except (OSError, ValueError, RuntimeError):
            pass
        return None

    def load(self) -> None:
        self._images.clear()
        self._records.clear()
        self._sources.clear()
        if self.root is None:
            return
        try:
            records = json.loads((self.root / "tripadvisor_comments.json").read_text(encoding="utf-8-sig"))
            if not isinstance(records, list):
                raise ValueError("TripAdvisor media input must be an array")
            for record in records:
                if not isinstance(record, dict) or not isinstance(record.get("source_url"), str):
                    continue
                images = record.get("images")
                if not isinstance(images, list):
                    continue
                paths = []
                for image in images:
                    if isinstance(image, dict) and image.get("downloaded") is True:
                        path = self._image_path(image.get("local_path"))
                        if path is not None and path not in paths:
                            paths.append(path)
                            if len(paths) == 3:
                                break
                if not paths:
                    continue
                payload_hash = hashlib.sha256(rfc8785.dumps(record)).hexdigest()
                image_ids = []
                for path in paths:
                    image_id = hashlib.sha256(f"{payload_hash}\0{path.relative_to(self.root)}".encode()).hexdigest()
                    image_ids.append(image_id)
                    self._images[image_id] = path
                self._records[(record["source_url"], payload_hash)] = tuple(image_ids)
                self._sources[record["source_url"]] = tuple(image_ids)
        except (OSError, ValueError, UnicodeError):
            self._images.clear()
            self._records.clear()
            self._sources.clear()
            logging.getLogger(__name__).warning("TripAdvisor photos are unavailable; search remains enabled")

    def image_id(self, source_uri: str, payload_hash: str | None) -> str | None:
        images = self.image_ids(source_uri, payload_hash)
        return images[0] if images else None

    def image_ids(self, source_uri: str, payload_hash: str | None) -> list[str]:
        return list(self._records.get((source_uri, payload_hash), ()))

    def source_image_ids(self, source_uri: str) -> list[str]:
        return [iid for iid in self._sources.get(source_uri, ()) if self.file(iid)]

    def photo_source_urls(self) -> set[str]:
        return {url for url, images in self._sources.items() if images}

    def file(self, image_id: str) -> Path | None:
        path = self._images.get(image_id)
        if path is not None and self.root is not None:
            try:
                resolved = path.resolve(strict=True)
                if resolved.is_relative_to(self.root / "images") and resolved.is_file():
                    return resolved
            except (OSError, RuntimeError):
                pass
        return None


@router.get("/{image_id}", name="tripadvisor_image", response_class=FileResponse)
def tripadvisor_image(image_id: str, request: Request):
    path = request.app.state.tripadvisor_media.file(image_id)
    if path is None:
        raise HTTPException(404, "Place photo is unavailable")
    return FileResponse(path, media_type="image/jpeg", headers={
        "Cache-Control": "public, max-age=3600", "X-Content-Type-Options": "nosniff",
    })
