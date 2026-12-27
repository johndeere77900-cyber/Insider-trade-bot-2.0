"""
Interface and metadata definition for the immutable SEC dataset archive layer.

The archive layer stores original SEC bulk zip files and their associated
durable metadata manifests. It is backend-agnostic (supporting filesystem,
and expandable to cloud object storage backends such as S3, R2, GCS).
"""

from __future__ import annotations

import io
import json
import re
import zipfile
import zlib
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Union

from os import PathLike

_SHA256_PATTERN = re.compile(r"[0-9a-f]{64}")


class ArchiveError(Exception):
    """Base exception for archive operations."""


class ArchiveExistsError(ArchiveError):
    """Raised when an attempt is made to overwrite an existing archive record with different content."""


class ArchiveIntegrityError(ArchiveError):
    """
    Raised when an existing immutable archive component fails integrity validation.

    The failing component is preserved. Nothing is uploaded, rewritten, or deleted.
    """


class ArchiveNotFoundError(ArchiveError):
    """Raised when a requested period is not found in the archive."""


@dataclass
class ArchiveMetadata:
    """
    Durable metadata representation for an archived SEC quarterly dataset.
    """
    period: str
    source: str = "SEC"
    source_url: str = ""
    sha256: str = ""
    retrieved_at: str = ""
    archive_path: str = ""
    validation_status: str = "validated"
    file_size_bytes: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> ArchiveMetadata:
        if not isinstance(data, dict):
            raise ValueError("Archive manifest must be a JSON object.")
        for field in (
            "period",
            "source",
            "source_url",
            "sha256",
            "retrieved_at",
            "archive_path",
            "validation_status",
        ):
            if field in data and not isinstance(data[field], str):
                raise ValueError(f"Archive manifest field '{field}' must be a string.")
        if "file_size_bytes" in data:
            size_value = data["file_size_bytes"]
            if isinstance(size_value, bool) or not isinstance(size_value, int):
                raise ValueError("Archive manifest field 'file_size_bytes' must be an integer.")
        return cls(
            period=str(data.get("period", "")),
            source=str(data.get("source", "")),
            source_url=str(data.get("source_url", "")),
            sha256=str(data.get("sha256", "")),
            retrieved_at=str(data.get("retrieved_at", "")),
            archive_path=str(data.get("archive_path", "")),
            validation_status=str(data.get("validation_status", "")),
            file_size_bytes=int(data.get("file_size_bytes", 0)),
        )


def _is_iso_timestamp(value: str) -> bool:
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def manifest_from_bytes(raw: bytes, period: str) -> ArchiveMetadata:
    """Parse an existing manifest without ever mutating it."""
    norm_period = str(period).strip().upper()
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise ArchiveIntegrityError(
            f"Archive integrity check failed for period '{norm_period}': the existing "
            "manifest is not valid UTF-8 JSON. The manifest is preserved and no ZIP "
            "was uploaded. Operator investigation is required."
        ) from exc

    try:
        return ArchiveMetadata.from_dict(data)
    except (TypeError, ValueError) as exc:
        raise ArchiveIntegrityError(
            f"Archive integrity check failed for period '{norm_period}': the existing "
            f"manifest structure or field types are invalid ({exc}). The manifest is "
            "preserved and no ZIP was uploaded. Operator investigation is required."
        ) from exc


def validate_manifest_for_recovery(
    meta: ArchiveMetadata,
    period: str,
    expected_sha256: str,
    expected_size_bytes: int,
) -> None:
    """
    Validate an existing manifest before a missing ZIP object is restored.

    Applies the same complete contract as main._verify_archive_integrity(): period
    identity, source, validation status, checksum format and equality, retrieved_at,
    archive_path, and positive file_size_bytes. Any failure raises
    ArchiveIntegrityError and the caller must stop without uploading or deleting.
    """
    norm_period = str(period).strip().upper()

    def _fail(detail: str) -> None:
        raise ArchiveIntegrityError(
            f"Archive integrity check failed for period '{norm_period}': {detail}. "
            "The existing manifest is preserved, no ZIP was uploaded, and no object "
            "was deleted. Operator investigation is required."
        )

    if not isinstance(meta, ArchiveMetadata):
        _fail("the existing manifest structure is invalid")

    manifest_period = str(getattr(meta, "period", "") or "").strip().upper()
    if manifest_period != norm_period:
        _fail(
            f"manifest period '{getattr(meta, 'period', '')}' does not match the "
            f"requested period '{norm_period}'"
        )

    source = str(getattr(meta, "source", "") or "").strip()
    if source.upper() != "SEC":
        _fail(f"the source field is missing or invalid ({source!r})")

    validation_status = str(getattr(meta, "validation_status", "") or "").strip().lower()
    if validation_status != "validated":
        _fail(
            "the validation_status field is missing or invalid "
            f"({getattr(meta, 'validation_status', '')!r})"
        )

    manifest_sha256 = str(getattr(meta, "sha256", "") or "").strip().lower()
    if not _SHA256_PATTERN.fullmatch(manifest_sha256):
        _fail(f"the sha256 field is missing or malformed ({getattr(meta, 'sha256', '')!r})")

    expected_sha = str(expected_sha256).strip().lower()
    if manifest_sha256 != expected_sha:
        _fail(
            f"the manifest sha256 {manifest_sha256} does not match the incoming ZIP "
            f"sha256 {expected_sha}"
        )

    retrieved_at = str(getattr(meta, "retrieved_at", "") or "").strip()
    if not retrieved_at or not _is_iso_timestamp(retrieved_at):
        _fail(f"the retrieved_at field is missing or invalid ({retrieved_at!r})")

    archive_path = str(getattr(meta, "archive_path", "") or "").strip()
    if not archive_path:
        _fail("the archive_path field is missing")

    file_size = getattr(meta, "file_size_bytes", None)
    if isinstance(file_size, bool) or not isinstance(file_size, int) or file_size <= 0:
        _fail(f"the file_size_bytes field is missing or invalid ({file_size!r})")
    if file_size != int(expected_size_bytes):
        _fail(
            f"the manifest file_size_bytes {file_size} does not match the incoming ZIP "
            f"size {expected_size_bytes}"
        )


_ZIP_READ_ERRORS = (
    zipfile.BadZipFile,
    zipfile.LargeZipFile,
    zlib.error,
    EOFError,
    OSError,
    ValueError,
    RuntimeError,
    NotImplementedError,
)


def _zip_entry_defect(zf: zipfile.ZipFile) -> Optional[str]:
    """
    Return why an open ZIP is not fully usable, or None when every entry is valid.

    The single shared contract for both recovery and fresh-download validation: the
    ZIP must contain at least one entry and every entry must pass the CRC test.
    """
    if not zf.namelist():
        return "the archive contains no entries"
    bad_entry = zf.testzip()
    if bad_entry is not None:
        return f"CRC check failed for entry {bad_entry!r}"
    return None


def validate_zip_bytes_for_recovery(raw: bytes, period: str) -> None:
    """
    Validate an orphan ZIP's structure and every entry CRC before recovery.

    A matching SHA-256 alone does not prove that the bytes are a usable ZIP. The
    ZIP must open, contain at least one entry, and pass ZipFile.testzip() for every
    entry. Any failure raises ArchiveIntegrityError. The caller must stop without
    creating a manifest, deleting the ZIP, or downloading a replacement.
    """
    norm_period = str(period).strip().upper()

    def _fail(detail: str, exc: Optional[BaseException] = None) -> None:
        error = ArchiveIntegrityError(
            f"Archive integrity check failed for period '{norm_period}': the orphan "
            f"ZIP is an invalid or unreadable ZIP ({detail}). The ZIP object is "
            "preserved, no manifest was created, and no SEC download was started. "
            "Operator action is required."
        )
        if exc is not None:
            raise error from exc
        raise error

    try:
        with zipfile.ZipFile(io.BytesIO(bytes(raw))) as zf:
            defect = _zip_entry_defect(zf)
            if defect is not None:
                _fail(defect)
    except ArchiveIntegrityError:
        raise
    except _ZIP_READ_ERRORS as exc:
        _fail(str(exc), exc)


def validate_zip_file_for_acquisition(path: Union[str, PathLike[str]], period: str) -> None:
    """
    Validate a freshly downloaded SEC ZIP file before any immutable persistence.

    Applies the same contract as validate_zip_bytes_for_recovery(): the ZIP must
    open, contain at least one entry, and pass ZipFile.testzip() for every entry so
    CRC failures, decompression errors and unreadable entries are caught. Any
    failure raises ArchiveIntegrityError. The caller must stop before uploading to
    R2 and before writing a manifest or provenance.
    """
    norm_period = str(period).strip().upper()

    def _fail(detail: str, exc: Optional[BaseException] = None) -> None:
        error = ArchiveIntegrityError(
            f"Archive integrity check failed for period '{norm_period}': the "
            f"downloaded ZIP is an invalid or unreadable ZIP ({detail}). Nothing was "
            "uploaded, no manifest or provenance was written, and no ingestion state "
            "was changed. Operator action is required."
        )
        if exc is not None:
            raise error from exc
        raise error

    try:
        with zipfile.ZipFile(path) as zf:
            defect = _zip_entry_defect(zf)
            if defect is not None:
                _fail(defect)
    except ArchiveIntegrityError:
        raise
    except _ZIP_READ_ERRORS as exc:
        _fail(str(exc), exc)


class SECArchiveInterface(ABC):
    """
    Provider-agnostic interface for storing and retrieving immutable SEC quarterly dataset archives.
    """

    @abstractmethod
    def exists(self, period: str) -> bool:
        """Return True if an archived ZIP exists for the given period."""

    @abstractmethod
    def is_incomplete(self, period: str) -> bool:
        """Return True if a partial/incomplete archive state exists for the given period."""

    @abstractmethod
    def delete_incomplete_archive(self, period: str) -> bool:
        """Safely remove partial archive state for period."""

    @abstractmethod
    def put(
        self,
        period: str,
        content: Union[str, bytes, bytearray],
        metadata: Optional[ArchiveMetadata] = None,
    ) -> ArchiveMetadata:
        """
        Store an original SEC archive ZIP and its metadata.

        Immutability rule:
        - If period does not exist: store ZIP and manifest.
        - If period exists and content SHA-256 matches existing: idempotent success.
        - If period exists and content SHA-256 differs: raise ArchiveExistsError.
        - Overwriting different content is strictly forbidden under all circumstances.
        """

    def zip_object_key(self, period: str) -> Optional[str]:
        """Return the backend object key of the archived ZIP, when it has one.

        Object-storage backends return the exact key they use (for example
        ``sec-archives/2026-Q1.zip``). Backends without object keys return None.
        """
        return None

    def manifest_object_key(self, period: str) -> Optional[str]:
        """Return the backend object key of the archived manifest, when it has one."""
        return None

    @abstractmethod
    def get(self, period: str) -> bytes:
        """
        Retrieve original SEC quarterly ZIP bytes for period.
        Raises ArchiveNotFoundError if missing.
        """

    def get_incomplete_zip(self, period: str) -> bytes:
        """
        Retrieve the ZIP component of an incomplete archive.

        This method is intentionally separate from get() because get()
        requires a complete archive with both ZIP and manifest.
        """
        raise NotImplementedError

    @abstractmethod
    def metadata(self, period: str) -> ArchiveMetadata:
        """
        Retrieve ArchiveMetadata manifest for period.
        Raises ArchiveNotFoundError if missing.
        """

    @abstractmethod
    def checksum(self, period: str) -> str:
        """
        Return the SHA-256 checksum of the archived ZIP for period.
        Raises ArchiveNotFoundError if missing.
        """

    @abstractmethod
    def list(self) -> List[str]:
        """Return a sorted list of archived dataset period strings (e.g., ['2006-Q1', '2006-Q2'])."""
