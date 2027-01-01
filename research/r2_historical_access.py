"""R2-backed historical SEC data access.

Architecture:
    Research request -> Neon operational lookup -> R2 pointer resolution ->
    manifest verification -> archive retrieval -> normalization/reconstruction ->
    research dataset.

This module provides the retrieval and verification primitives. It never writes
to R2 or Neon.
"""

from __future__ import annotations

import hashlib
import io
import zipfile
from dataclasses import dataclass
from typing import Any, Callable


class HistoricalAccessError(Exception):
    """Raised when historical data cannot be verified or retrieved."""


@dataclass(frozen=True)
class VerifiedArchive:
    period: str
    archive_object_key: str
    manifest_object_key: str
    sha256: str
    file_size_bytes: int
    zip_bytes: bytes
    zip_entry_count: int


def verify_and_load_archive(
    archive_backend: Any,
    period: str,
    *,
    expected_sha256: str | None = None,
    expected_size: int | None = None,
) -> VerifiedArchive:
    """Verify an R2 archive and return its bytes.

    Raises HistoricalAccessError on any verification failure.
    """
    norm_period = str(period or "").strip().upper()
    if not norm_period:
        raise HistoricalAccessError("period is required")

    try:
        meta = archive_backend.metadata(norm_period)
    except Exception as exc:
        raise HistoricalAccessError(f"manifest not found for {norm_period}: {exc}") from exc

    manifest_period = str(getattr(meta, "period", "") or "").strip().upper()
    if manifest_period != norm_period:
        raise HistoricalAccessError(
            f"manifest period mismatch: {manifest_period!r} != {norm_period!r}"
        )
    manifest_source = str(getattr(meta, "source", "") or "").strip().upper()
    if manifest_source != "SEC":
        raise HistoricalAccessError(f"unexpected manifest source: {manifest_source!r}")
    manifest_status = str(getattr(meta, "validation_status", "") or "").strip().lower()
    if manifest_status != "validated":
        raise HistoricalAccessError(f"manifest not validated: {manifest_status!r}")

    manifest_sha = str(getattr(meta, "sha256", "") or "").strip().lower()
    if not manifest_sha:
        raise HistoricalAccessError("manifest sha256 is missing")
    declared_size = getattr(meta, "file_size_bytes", None)
    if not isinstance(declared_size, int) or declared_size <= 0:
        raise HistoricalAccessError("manifest file size is invalid")

    zip_key = None
    manifest_key = None
    try:
        zip_key = archive_backend.zip_object_key(norm_period)
    except Exception:
        zip_key = f"sec-archives/{norm_period}.zip"
    try:
        manifest_key = archive_backend.manifest_object_key(norm_period)
    except Exception:
        manifest_key = f"sec-archives/{norm_period}.json"

    try:
        zip_bytes = archive_backend.get(norm_period)
    except Exception as exc:
        raise HistoricalAccessError(f"archive retrieval failed for {norm_period}: {exc}") from exc

    if len(zip_bytes) != declared_size:
        raise HistoricalAccessError(
            f"size mismatch for {norm_period}: declared {declared_size}, actual {len(zip_bytes)}"
        )
    actual_sha = hashlib.sha256(zip_bytes).hexdigest()
    if actual_sha != manifest_sha:
        raise HistoricalAccessError(
            f"checksum mismatch for {norm_period}: manifest {manifest_sha}, actual {actual_sha}"
        )
    if expected_sha256 is not None and actual_sha != str(expected_sha256).strip().lower():
        raise HistoricalAccessError(
            f"expected checksum mismatch for {norm_period}"
        )
    if expected_size is not None and len(zip_bytes) != int(expected_size):
        raise HistoricalAccessError(
            f"expected size mismatch for {norm_period}"
        )

    try:
        with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
            if zf.testzip() is not None:
                raise HistoricalAccessError(f"ZIP CRC failure for {norm_period}")
            entry_count = len(zf.namelist())
    except zipfile.BadZipFile as exc:
        raise HistoricalAccessError(f"corrupt ZIP for {norm_period}: {exc}") from exc

    return VerifiedArchive(
        period=norm_period,
        archive_object_key=str(zip_key),
        manifest_object_key=str(manifest_key),
        sha256=actual_sha,
        file_size_bytes=len(zip_bytes),
        zip_bytes=zip_bytes,
        zip_entry_count=entry_count,
    )
