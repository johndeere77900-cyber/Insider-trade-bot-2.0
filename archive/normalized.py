"""Normalized, compressed quarterly Parquet archives for historical SEC research.

This module adds a second immutable archive component alongside the original SEC
quarterly ZIPs: a deterministic, compressed Parquet file containing the
normalized transactions for one quarter, plus a versioned manifest that links it
back to the original source ZIP.

The original SEC ZIPs and their JSON manifests are never modified. Normalized
objects live under the lock-protected prefix ``sec-archives/normalized/`` and
use the same fail-closed, conflict-aware write semantics as the source archive.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import tempfile
import threading
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

import pyarrow as pa
import pyarrow.parquet as pq

from archive.interface import (
    ArchiveError,
    ArchiveExistsError,
    ArchiveMetadata,
    _is_iso_timestamp,
    validate_manifest_for_recovery,
)
try:
    from archive.s3 import _is_not_found_exception
except ImportError:  # pragma: no cover
    def _is_not_found_exception(exc):
        return False
from data.sec_dataset_pipeline import (
    NormalizedBulkTransaction,
    normalize_bulk_record,
    parse_dataset_zip,
    summarize_validation_diagnostics,
    validate_bulk_record,
)

NORMALIZED_PREFIX_DEFAULT = "sec-archives/normalized/"
NORMALIZED_MANIFEST_FORMAT = "normalized-parquet-manifest"
NORMALIZED_MANIFEST_VERSION = "1"
PARSER_VERSION = "sec-bulk-parser-1"
NORMALIZED_SCHEMA_VERSION = "1"
PARQUET_COMPRESSION = "zstd"
PARQUET_ENGINE_VERSION = "pyarrow-18.1.0"

NORMALIZED_PARQUET_SCHEMA = pa.schema(
    [
        pa.field("accession_number", pa.string(), nullable=False),
        pa.field("issuer_cik", pa.string(), nullable=False),
        pa.field("issuer_name", pa.string()),
        pa.field("ticker", pa.string()),
        pa.field("reporting_owner_name", pa.string()),
        pa.field("reporting_owner_cik", pa.string()),
        pa.field("transaction_date", pa.string()),
        pa.field("filing_date", pa.string()),
        pa.field("transaction_code", pa.string()),
        pa.field("security_title", pa.string()),
        pa.field("shares", pa.float64()),
        pa.field("price_per_share", pa.float64()),
        pa.field("transaction_type", pa.string()),
        pa.field("acquired_disposed", pa.string()),
        pa.field("ownership_type", pa.string()),
        pa.field("ownership_nature", pa.string()),
        pa.field("source_url", pa.string()),
        pa.field("is_amendment", pa.bool_()),
        pa.field("date_of_orig_submission", pa.string()),
        pa.field("raw_payload_json", pa.string()),
        pa.field("source", pa.string()),
        pa.field("record_hash", pa.string(), nullable=False),
        pa.field("form_type", pa.string()),
        pa.field("source_period", pa.string(), nullable=False),
    ]
)


class NormalizedArchiveError(Exception):
    """Base exception for normalized archive operations."""


class NormalizedArchiveExistsError(NormalizedArchiveError):
    """Raised when an attempt is made to overwrite an existing normalized object with different content."""


class NormalizedArchiveNotFoundError(NormalizedArchiveError):
    """Raised when a requested normalized period is missing."""


class NormalizedArchiveIntegrityError(NormalizedArchiveError):
    """Raised when a normalized object fails integrity validation."""


class NormalizedRecordValidationError(NormalizedArchiveIntegrityError):
    """Raised when a period contains rejected records and cannot be exported.

    Carries bounded, sanitized aggregated diagnostics that explain the
    rejection without exposing record content.
    """

    def __init__(self, message: str, diagnostics: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.diagnostics = diagnostics or {}


@dataclass
class NormalizedArchiveManifest:
    """Versioned manifest for a normalized quarterly Parquet archive."""

    period: str
    manifest_format: str = NORMALIZED_MANIFEST_FORMAT
    manifest_version: str = NORMALIZED_MANIFEST_VERSION
    source: str = "SEC"
    source_identity: str = ""
    source_zip_object_key: str = ""
    source_zip_sha256: str = ""
    source_zip_size_bytes: int = 0
    parser_version: str = PARSER_VERSION
    normalized_schema_version: str = NORMALIZED_SCHEMA_VERSION
    parquet_object_key: str = ""
    parquet_sha256: str = ""
    parquet_size_bytes: int = 0
    parquet_compression: str = PARQUET_COMPRESSION
    row_count: int = 0
    schema_fields: List[str] = field(default_factory=list)
    fields: List[str] = field(default_factory=list)
    record_identity_verified: bool = True
    record_identity_verification: str = "passed"
    created_at: str = ""
    # Source-record accounting for lossless normalization. Quarantined records
    # are retained in audit form (counts + sanitized diagnostics) instead of
    # being silently dropped or aborting the whole period export.
    source_record_count: int = 0
    valid_record_count: int = 0
    quarantined_record_count: int = 0
    validation_diagnostics: Optional[Dict[str, Any]] = None

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        # Preserve an explicitly supplied empty alias instead of silently
        # normalizing it into schema_fields. Legacy omission is handled in
        # from_dict(), where a missing or null fields value becomes the alias.
        if data.get("fields") is None:
            data["fields"] = list(data.get("schema_fields") or [])
        if data.get("schema_fields") is None:
            data["schema_fields"] = list(data.get("fields") or [])
        return data

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "NormalizedArchiveManifest":
        if not isinstance(data, dict):
            raise ValueError("Normalized manifest must be a JSON object.")
        required = [
            "period",
            "manifest_format",
            "manifest_version",
            "source",
            "source_identity",
            "source_zip_object_key",
            "source_zip_sha256",
            "source_zip_size_bytes",
            "parser_version",
            "normalized_schema_version",
            "parquet_object_key",
            "parquet_sha256",
            "parquet_size_bytes",
            "parquet_compression",
            "row_count",
            "schema_fields",
            "record_identity_verified",
            "record_identity_verification",
            "created_at",
        ]
        for key in required:
            if key not in data:
                raise ValueError(f"Normalized manifest missing required field '{key}'.")
        # strict types
        def _str_field(name):
            if not isinstance(data[name], str):
                raise ValueError(f"Normalized manifest field '{name}' must be a string.")
            return data[name]
        def _int_field(name):
            v = data[name]
            if isinstance(v, bool) or not isinstance(v, int):
                raise ValueError(f"Normalized manifest field '{name}' must be an integer.")
            return v
        period = _str_field("period")
        manifest_format = _str_field("manifest_format")
        manifest_version = _str_field("manifest_version")
        source = _str_field("source")
        source_identity = _str_field("source_identity")
        source_zip_object_key = _str_field("source_zip_object_key")
        source_zip_sha256 = _str_field("source_zip_sha256")
        source_zip_size_bytes = _int_field("source_zip_size_bytes")
        parser_version = _str_field("parser_version")
        normalized_schema_version = _str_field("normalized_schema_version")
        parquet_object_key = _str_field("parquet_object_key")
        parquet_sha256 = _str_field("parquet_sha256")
        parquet_size_bytes = _int_field("parquet_size_bytes")
        parquet_compression = _str_field("parquet_compression")
        row_count = _int_field("row_count")
        if not isinstance(data["schema_fields"], list) or not data["schema_fields"]:
            raise ValueError("Normalized manifest field 'schema_fields' must be a non-empty list.")
        if not all(isinstance(x, str) for x in data["schema_fields"]):
            raise ValueError("Normalized manifest field 'schema_fields' entries must be strings.")
        schema_fields = list(data["schema_fields"])
        if "fields" in data and data["fields"] is not None:
            if not isinstance(data["fields"], list) or not all(isinstance(x, str) for x in data["fields"]):
                raise ValueError("Normalized manifest field 'fields' must be a list of strings.")
            fields = list(data["fields"])
            if fields != schema_fields:
                raise ValueError(
                    "Normalized manifest field 'fields' must match 'schema_fields'."
                )
        else:
            # Legacy compatibility: a genuinely omitted or null alias inherits
            # schema_fields.
            fields = list(schema_fields)
        if not isinstance(data["record_identity_verified"], bool):
            raise ValueError("Normalized manifest field 'record_identity_verified' must be a boolean.")
        record_identity_verified = data["record_identity_verified"]
        record_identity_verification = _str_field("record_identity_verification")
        created_at = _str_field("created_at")
        # validations
        import re as _re
        if not _re.fullmatch(r"[0-9a-f]{64}", source_zip_sha256.lower()):
            raise ValueError("Invalid source_zip_sha256.")
        if not _re.fullmatch(r"[0-9a-f]{64}", parquet_sha256.lower()):
            raise ValueError("Invalid parquet_sha256.")
        if source_zip_size_bytes <= 0 or parquet_size_bytes <= 0:
            raise ValueError("Invalid size field.")
        if row_count < 0:
            raise ValueError("Invalid row_count.")
        if source_zip_object_key.strip() == "":
            raise ValueError("Invalid source_zip_object_key.")
        if parquet_object_key.strip() == "":
            raise ValueError("Invalid parquet_object_key.")
        if period.strip() == "":
            raise ValueError("Invalid period.")
        if source_identity.strip() == "":
            raise ValueError("Invalid source_identity.")
        if created_at.strip() == "" or not _is_iso_timestamp(created_at):
            raise ValueError("Invalid created_at.")
        if source.strip().upper() != "SEC":
            raise ValueError("Invalid source.")
        # manifest version etc checked later; basic non-empty
        if manifest_format.strip() == "":
            raise ValueError("Invalid manifest_format.")
        if manifest_version.strip() == "":
            raise ValueError("Invalid manifest_version.")
        if parser_version.strip() == "":
            raise ValueError("Invalid parser_version.")
        if normalized_schema_version.strip() == "":
            raise ValueError("Invalid normalized_schema_version.")
        if parquet_compression.strip() == "":
            raise ValueError("Invalid parquet_compression.")
        if record_identity_verification.strip() == "":
            raise ValueError("Invalid record_identity_verification.")
        # Optional lossless-normalization accounting fields. Older manifests
        # may omit them; treat as zero / no diagnostics in that case.
        source_record_count = 0
        if "source_record_count" in data and data["source_record_count"] is not None:
            v = data["source_record_count"]
            if isinstance(v, bool) or not isinstance(v, int) or v < 0:
                raise ValueError("Invalid source_record_count.")
            source_record_count = v
        valid_record_count = 0
        if "valid_record_count" in data and data["valid_record_count"] is not None:
            v = data["valid_record_count"]
            if isinstance(v, bool) or not isinstance(v, int) or v < 0:
                raise ValueError("Invalid valid_record_count.")
            valid_record_count = v
        quarantined_record_count = 0
        if "quarantined_record_count" in data and data["quarantined_record_count"] is not None:
            v = data["quarantined_record_count"]
            if isinstance(v, bool) or not isinstance(v, int) or v < 0:
                raise ValueError("Invalid quarantined_record_count.")
            quarantined_record_count = v
        validation_diagnostics = data.get("validation_diagnostics", None)
        if validation_diagnostics is not None and not isinstance(validation_diagnostics, dict):
            raise ValueError("Invalid validation_diagnostics.")
        return cls(
            period=period,
            manifest_format=manifest_format,
            manifest_version=manifest_version,
            source=source,
            source_identity=source_identity,
            source_zip_object_key=source_zip_object_key,
            source_zip_sha256=source_zip_sha256,
            source_zip_size_bytes=source_zip_size_bytes,
            parser_version=parser_version,
            normalized_schema_version=normalized_schema_version,
            parquet_object_key=parquet_object_key,
            parquet_sha256=parquet_sha256,
            parquet_size_bytes=parquet_size_bytes,
            parquet_compression=parquet_compression,
            row_count=row_count,
            schema_fields=schema_fields,
            fields=fields,
            record_identity_verified=record_identity_verified,
            record_identity_verification=record_identity_verification,
            created_at=created_at,
            source_record_count=source_record_count,
            valid_record_count=valid_record_count,
            quarantined_record_count=quarantined_record_count,
            validation_diagnostics=validation_diagnostics,
        )

def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def manifests_equivalent(left: Any, right: Any, *, ignore_created_at: bool = True) -> bool:
    """Compare two normalized manifests, ignoring only volatile ``created_at``.

    Accepts manifests or their dict forms. Every other field must match exactly.
    """
    def _as_dict(value: Any) -> Dict[str, Any]:
        if isinstance(value, NormalizedArchiveManifest):
            return value.to_dict()
        if isinstance(value, dict):
            return dict(value)
        raise TypeError(
            "Manifest comparison requires NormalizedArchiveManifest or dict values."
        )

    left_dict = _as_dict(left)
    right_dict = _as_dict(right)
    if ignore_created_at:
        left_dict.pop("created_at", None)
        right_dict.pop("created_at", None)
    return left_dict == right_dict


def _normalize_period(period: str) -> str:
    from data.acquisition_state import AcquisitionStateManager

    return AcquisitionStateManager.normalize_period(period)


def _records_to_table(records: Sequence[NormalizedBulkTransaction]) -> pa.Table:
    rows = []
    for rec in records:
        rows.append(
            {
                "accession_number": rec.accession_number,
                "issuer_cik": rec.issuer_cik,
                "issuer_name": rec.issuer_name,
                "ticker": rec.ticker,
                "reporting_owner_name": rec.reporting_owner_name,
                "reporting_owner_cik": rec.reporting_owner_cik,
                "transaction_date": rec.transaction_date,
                "filing_date": rec.filing_date,
                "transaction_code": rec.transaction_code,
                "security_title": rec.security_title,
                "shares": rec.shares,
                "price_per_share": rec.price_per_share,
                "transaction_type": rec.transaction_type,
                "acquired_disposed": rec.acquired_disposed,
                "ownership_type": rec.ownership_type,
                "ownership_nature": rec.ownership_nature,
                "source_url": rec.source_url,
                "is_amendment": bool(rec.is_amendment),
                "date_of_orig_submission": rec.date_of_orig_submission,
                "raw_payload_json": json.dumps(rec.raw_payload or {}, sort_keys=True, default=str),
                "source": rec.source or "SEC",
                "record_hash": rec.record_hash,
                "form_type": rec.form_type,
                "source_period": rec.source_period,
            }
        )
    return pa.Table.from_pylist(rows, schema=NORMALIZED_PARQUET_SCHEMA)


def _table_to_records(table: pa.Table, period: str) -> List[NormalizedBulkTransaction]:
    records: List[NormalizedBulkTransaction] = []
    for row in table.to_pylist():
        raw_payload = {}
        if row.get("raw_payload_json"):
            try:
                raw_payload = json.loads(row["raw_payload_json"])
            except (TypeError, ValueError):
                raw_payload = {}
        records.append(
            NormalizedBulkTransaction(
                accession_number=row.get("accession_number") or "",
                issuer_cik=row.get("issuer_cik") or "",
                issuer_name=row.get("issuer_name"),
                ticker=row.get("ticker"),
                reporting_owner_name=row.get("reporting_owner_name"),
                reporting_owner_cik=row.get("reporting_owner_cik"),
                transaction_date=row.get("transaction_date"),
                filing_date=row.get("filing_date"),
                transaction_code=row.get("transaction_code"),
                security_title=row.get("security_title"),
                shares=row.get("shares"),
                price_per_share=row.get("price_per_share"),
                transaction_type=row.get("transaction_type"),
                acquired_disposed=row.get("acquired_disposed"),
                ownership_type=row.get("ownership_type"),
                ownership_nature=row.get("ownership_nature"),
                source_url=row.get("source_url") or "",
                is_amendment=bool(row.get("is_amendment")),
                date_of_orig_submission=row.get("date_of_orig_submission"),
                raw_payload=raw_payload,
                source=row.get("source") or "SEC",
                record_hash=row.get("record_hash"),
                form_type=row.get("form_type") or "4",
                source_period=row.get("source_period") or period,
            )
        )
    return records


def build_normalized_parquet(
    period: str,
    zip_bytes: bytes,
    source_manifest: Any,
    *,
    source_zip_object_key: str = "",
    source_zip_sha256: str = "",
    source_zip_size_bytes: int = 0,
    source_identity: str = "",
) -> Tuple[bytes, NormalizedArchiveManifest]:
    """Build deterministic compressed Parquet bytes and a normalized manifest.

    Verifies source identity, checksum, size, and ZIP CRC before parsing. Uses
    the existing SEC parser and normalizer. Fails on duplicate record identities
    or silently dropped records.
    """
    norm_period = _normalize_period(period)

    # Source verification
    if source_zip_sha256 == "":
        source_zip_sha256 = _sha256_bytes(zip_bytes)
    actual_sha = _sha256_bytes(zip_bytes)
    if source_zip_sha256 and source_zip_sha256.lower() != actual_sha:
        raise NormalizedArchiveIntegrityError(
            f"Source ZIP SHA-256 mismatch for period '{norm_period}'."
        )
    if source_zip_size_bytes and source_zip_size_bytes != len(zip_bytes):
        raise NormalizedArchiveIntegrityError(
            f"Source ZIP size mismatch for period '{norm_period}'."
        )
    if source_zip_size_bytes == 0:
        source_zip_size_bytes = len(zip_bytes)
    if source_zip_sha256 == "":
        source_zip_sha256 = actual_sha

    # Validate original SEC source manifest against period, SHA and size.
    if source_manifest is None:
        raise NormalizedArchiveIntegrityError(
            f"Source manifest is required for period '{norm_period}'."
        )
    try:
        validate_manifest_for_recovery(
            source_manifest, norm_period, actual_sha, len(zip_bytes)
        )
    except Exception as exc:
        raise NormalizedArchiveIntegrityError(str(exc)) from exc

    # ZIP CRC / structure
    from archive.interface import validate_zip_bytes_for_recovery

    try:
        validate_zip_bytes_for_recovery(zip_bytes, norm_period)
    except Exception as exc:
        raise NormalizedArchiveIntegrityError(str(exc)) from exc

    # Manifest linkage derived from validated original SEC manifest
    manifest_source_url = getattr(source_manifest, "source_url", "") or getattr(
        source_manifest, "source_identity", ""
    )
    manifest_archive_path = getattr(source_manifest, "archive_path", "") or ""
    if source_identity:
        if source_identity != manifest_source_url:
            raise NormalizedArchiveIntegrityError(
                f"Source identity override mismatch for period '{norm_period}'."
            )
    else:
        source_identity = manifest_source_url
    if source_zip_object_key:
        if source_zip_object_key != manifest_archive_path:
            raise NormalizedArchiveIntegrityError(
                f"Source ZIP object key override mismatch for period '{norm_period}'."
            )
    else:
        source_zip_object_key = manifest_archive_path
    src_url = source_identity
    if not src_url:
        raise NormalizedArchiveIntegrityError(
            f"Source identity is missing for period '{norm_period}'."
        )
    if not source_zip_object_key:
        raise NormalizedArchiveIntegrityError(
            f"Source ZIP object key is missing for period '{norm_period}'."
        )

    # Parse + normalize
    raw_records = list(parse_dataset_zip(zip_bytes, source_url=src_url))
    if not raw_records:
        raise NormalizedArchiveIntegrityError(
            f"No records parsed from source ZIP for period '{norm_period}'."
        )

    normalized: List[NormalizedBulkTransaction] = []
    invalid_count = 0
    invalid_record_issues = []
    for raw in raw_records:
        norm_tx = normalize_bulk_record(raw)
        norm_tx.source_period = norm_period
        val = validate_bulk_record(norm_tx)
        if not val.is_valid:
            invalid_count += 1
            invalid_record_issues.append(list(val.issues))
            continue
        normalized.append(norm_tx)

    # Lossless normalization: invalid records are quarantined (counted and
    # reported with sanitized diagnostics) rather than aborting the entire
    # period. Valid records are still published. No source record is silently
    # dropped: source_record_count == valid + quarantined.
    diagnostics = None
    if invalid_count > 0:
        diagnostics = summarize_validation_diagnostics(
            len(raw_records),
            len(normalized),
            invalid_record_issues,
        )

    if len(normalized) + invalid_count != len(raw_records):
        raise NormalizedArchiveIntegrityError(
            f"Record accounting mismatch for period '{norm_period}': "
            f"parsed {len(raw_records)}, valid {len(normalized)}, "
            f"quarantined {invalid_count}."
        )

    # Duplicate detection
    seen_hashes: set[str] = set()
    for rec in normalized:
        key = rec.record_hash or ""
        if not key:
            continue
        if key in seen_hashes:
            raise NormalizedArchiveIntegrityError(
                f"Duplicate record identity detected for period '{norm_period}': {key}"
            )
        seen_hashes.add(key)

    # Accounting is now normalized + quarantined == raw_records (checked above).
    pass

    # Deterministic sort by record identity
    normalized.sort(key=lambda r: (r.record_hash or "", r.accession_number or ""))

    table = _records_to_table(normalized)

    # Write Parquet deterministically
    buf = io.BytesIO()
    pq.write_table(
        table,
        buf,
        compression=PARQUET_COMPRESSION,
        use_dictionary=True,
        write_statistics=True,
        version="2.6",
    )
    parquet_bytes = buf.getvalue()

    manifest = NormalizedArchiveManifest(
        period=norm_period,
        source="SEC",
        source_identity=src_url,
        source_zip_object_key=source_zip_object_key,
        source_zip_sha256=source_zip_sha256,
        source_zip_size_bytes=source_zip_size_bytes,
        parser_version=PARSER_VERSION,
        normalized_schema_version=NORMALIZED_SCHEMA_VERSION,
        parquet_object_key="",  # filled by caller/store
        parquet_sha256=_sha256_bytes(parquet_bytes),
        parquet_size_bytes=len(parquet_bytes),
        parquet_compression=PARQUET_COMPRESSION,
        row_count=len(normalized),
        schema_fields=list(NORMALIZED_PARQUET_SCHEMA.names),
        fields=list(NORMALIZED_PARQUET_SCHEMA.names),
        record_identity_verified=True,
        record_identity_verification="passed",
        created_at=datetime.now(timezone.utc).isoformat(),
        source_record_count=len(raw_records),
        valid_record_count=len(normalized),
        quarantined_record_count=invalid_count,
        validation_diagnostics=diagnostics,
    )

    return parquet_bytes, manifest


class NormalizedArchiveInterface:
    """Backend-agnostic interface for normalized Parquet archives."""

    def exists(self, period: str) -> bool:
        raise NotImplementedError

    def is_incomplete(self, period: str) -> bool:
        raise NotImplementedError

    def parquet_object_key(self, period: str) -> Optional[str]:
        raise NotImplementedError

    def manifest_object_key(self, period: str) -> Optional[str]:
        raise NotImplementedError

    def put(
        self,
        period: str,
        parquet_bytes: bytes,
        manifest: NormalizedArchiveManifest,
    ) -> NormalizedArchiveManifest:
        raise NotImplementedError

    def get_parquet(self, period: str) -> bytes:
        raise NotImplementedError

    def get_manifest(self, period: str) -> NormalizedArchiveManifest:
        raise NotImplementedError

    def list(self) -> List[str]:
        raise NotImplementedError

    def recover(self, period, parquet_bytes=None, manifest=None, *args, **kwargs):
        raise NotImplementedError


class FilesystemNormalizedArchive(NormalizedArchiveInterface):
    """Local filesystem backend for normalized Parquet archives."""

    def __init__(self, base_path: str = "data/normalized_archive") -> None:
        self.base_path = os.path.abspath(base_path)
        os.makedirs(self.base_path, exist_ok=True)
        self._publish_lock = threading.Lock()

    def _normalize_period(self, period: str) -> str:
        return _normalize_period(period)

    def _parquet_path(self, period: str) -> str:
        return os.path.join(self.base_path, f"{_normalize_period(period)}.parquet")

    def _manifest_path(self, period: str) -> str:
        return os.path.join(self.base_path, f"{_normalize_period(period)}.json")

    def parquet_object_key(self, period: str) -> Optional[str]:
        return f"{_normalize_period(period)}.parquet"

    def manifest_object_key(self, period: str) -> Optional[str]:
        return f"{_normalize_period(period)}.json"

    def exists(self, period: str) -> bool:
        return os.path.exists(self._parquet_path(period)) and os.path.exists(
            self._manifest_path(period)
        )

    def is_incomplete(self, period: str) -> bool:
        p = os.path.exists(self._parquet_path(period))
        m = os.path.exists(self._manifest_path(period))
        return (p and not m) or (m and not p)

    def read_pair_components(self, period: str) -> Dict[str, Any]:
        parquet_path = self._parquet_path(period)
        manifest_path = self._manifest_path(period)
        parquet_exists = os.path.exists(parquet_path)
        manifest_exists = os.path.exists(manifest_path)
        parquet_bytes = None
        manifest = None
        if parquet_exists:
            with open(parquet_path, "rb") as handle:
                parquet_bytes = handle.read()
        if manifest_exists:
            with open(manifest_path, "r", encoding="utf-8") as handle:
                manifest = NormalizedArchiveManifest.from_dict(json.load(handle))
        return {
            "parquet_exists": parquet_exists,
            "manifest_exists": manifest_exists,
            "parquet_bytes": parquet_bytes,
            "manifest": manifest,
        }

    def list(self) -> List[str]:
        periods = []
        for fname in os.listdir(self.base_path):
            if fname.endswith(".json"):
                period = fname[:-5]
                if os.path.exists(os.path.join(self.base_path, f"{period}.parquet")):
                    periods.append(period)
        periods.sort()
        return periods

    def get_parquet(self, period: str) -> bytes:
        if self.is_incomplete(period):
            raise NormalizedArchiveIntegrityError(
                f"Incomplete normalized archive pair for period '{period}'."
            )
        if not self.exists(period):
            raise NormalizedArchiveNotFoundError(
                f"Normalized archive for period '{period}' does not exist."
            )
        with open(self._parquet_path(period), "rb") as f:
            return f.read()

    def get_manifest(self, period: str) -> NormalizedArchiveManifest:
        if self.is_incomplete(period):
            raise NormalizedArchiveIntegrityError(
                f"Incomplete normalized archive pair for period '{period}'."
            )
        if not self.exists(period):
            raise NormalizedArchiveNotFoundError(
                f"Normalized manifest for period '{period}' does not exist."
            )
        with open(self._manifest_path(period), "r", encoding="utf-8") as f:
            data = json.load(f)
        return NormalizedArchiveManifest.from_dict(data)

    def put(
        self,
        period: str,
        parquet_bytes: bytes,
        manifest: NormalizedArchiveManifest,
    ) -> NormalizedArchiveManifest:
        norm_period = _normalize_period(period)
        parquet_path = self._parquet_path(norm_period)
        manifest_path = self._manifest_path(norm_period)

        calc_sha = _sha256_bytes(parquet_bytes)
        calc_size = len(parquet_bytes)

        # Prepare incoming manifest copy with keys/checksums
        _incoming_dict = manifest.to_dict()
        _incoming_dict["parquet_object_key"] = f"{norm_period}.parquet"
        _incoming_dict["parquet_sha256"] = calc_sha
        _incoming_dict["parquet_size_bytes"] = calc_size
        incoming = NormalizedArchiveManifest.from_dict(_incoming_dict)

        with self._publish_lock:
            parquet_exists = os.path.exists(parquet_path)
            manifest_exists = os.path.exists(manifest_path)

            # Detect one-sided (partial) object state before any idempotency handling.
            if parquet_exists != manifest_exists:
                raise NormalizedArchiveIntegrityError(
                    f"Incomplete normalized archive pair for period '{norm_period}'."
                )

            # Idempotency / conflict handling
            if parquet_exists or manifest_exists:
                existing_sha = None
                if parquet_exists:
                    with open(parquet_path, "rb") as f:
                        existing_bytes = f.read()
                    existing_sha = _sha256_bytes(existing_bytes)
                    if existing_sha != calc_sha:
                        raise NormalizedArchiveExistsError(
                            f"Normalized parquet for period '{norm_period}' already exists "
                            f"with different SHA-256 ({existing_sha} vs {calc_sha})."
                        )
                existing_manifest = None
                if manifest_exists:
                    with open(manifest_path, "r", encoding="utf-8") as f:
                        existing_manifest = NormalizedArchiveManifest.from_dict(json.load(f))
                if existing_manifest is not None:
                    if manifests_equivalent(existing_manifest, incoming):
                        return existing_manifest
                    raise NormalizedArchiveExistsError(
                        f"Normalized manifest for period '{norm_period}' conflicts with incoming manifest."
                    )
            # Stage locally first
            stage_dir = tempfile.mkdtemp(prefix="normalized_stage_", dir=self.base_path)
            stage_parquet = os.path.join(stage_dir, f"{norm_period}.parquet")
            stage_manifest = os.path.join(stage_dir, f"{norm_period}.json")
            try:
                with open(stage_parquet, "wb") as f:
                    f.write(parquet_bytes)
                # validate staged parquet
                staged_table = pq.read_table(stage_parquet)
                if staged_table.num_rows != incoming.row_count:
                    raise NormalizedArchiveIntegrityError(
                        "Staged parquet row count does not match manifest."
                    )
                if not staged_table.schema.equals(NORMALIZED_PARQUET_SCHEMA):
                    raise NormalizedArchiveIntegrityError(
                        "Staged parquet schema does not match expected schema."
                    )
                with open(stage_manifest, "w", encoding="utf-8") as f:
                    json.dump(incoming.to_dict(), f, indent=2)
                # no-clobber publish: never replace an existing final object
                try:
                    os.link(stage_parquet, parquet_path)
                except FileExistsError:
                    with open(parquet_path, "rb") as _f:
                        _existing_bytes = _f.read()
                    if _sha256_bytes(_existing_bytes) != calc_sha:
                        raise NormalizedArchiveExistsError(
                            f"Normalized parquet for period '{norm_period}' already exists "
                            f"with different SHA-256."
                        )
                try:
                    os.link(stage_manifest, manifest_path)
                except FileExistsError:
                    with open(manifest_path, "r", encoding="utf-8") as _f:
                        _competing_manifest = NormalizedArchiveManifest.from_dict(json.load(_f))
                    if manifests_equivalent(_competing_manifest, incoming):
                        return _competing_manifest
                    raise NormalizedArchiveExistsError(
                        f"Normalized manifest for period '{norm_period}' conflicts with incoming manifest."
                    )
            except NormalizedArchiveIntegrityError:
                raise
            except Exception as exc:
                raise NormalizedArchiveIntegrityError(f"Staged validation/publish failed: {exc}") from exc
            finally:
                for pth in (stage_parquet, stage_manifest):
                    try:
                        if os.path.exists(pth):
                            os.remove(pth)
                    except OSError:
                        pass
                try:
                    os.rmdir(stage_dir)
                except OSError:
                    pass

            return incoming

class S3NormalizedArchive(NormalizedArchiveInterface):
    """S3/R2 backend for normalized Parquet archives."""

    def __init__(
        self,
        bucket: Optional[str] = None,
        prefix: Optional[str] = None,
        endpoint_url: Optional[str] = None,
        region_name: Optional[str] = None,
        aws_access_key_id: Optional[str] = None,
        aws_secret_access_key: Optional[str] = None,
        s3_client: Optional[Any] = None,
    ) -> None:
        self.bucket = bucket or os.getenv("SEC_ARCHIVE_BUCKET", "")
        p = prefix if prefix is not None else os.getenv(
            "SEC_NORMALIZED_ARCHIVE_PREFIX", NORMALIZED_PREFIX_DEFAULT
        )
        if p and not p.endswith("/"):
            p += "/"
        self.prefix = p
        self._endpoint_url = endpoint_url or os.getenv("SEC_ARCHIVE_ENDPOINT_URL")
        self._region_name = region_name or os.getenv("AWS_REGION") or "auto"
        self._aws_access_key_id = aws_access_key_id or os.getenv("AWS_ACCESS_KEY_ID")
        self._aws_secret_access_key = aws_secret_access_key or os.getenv("AWS_SECRET_ACCESS_KEY")
        self._client = s3_client
        self._publish_lock = threading.Lock()

    def _get_client(self) -> Any:
        if self._client is not None:
            return self._client
        if not self.bucket:
            raise NormalizedArchiveError("Bucket is required for S3 normalized archive.")
        try:
            import boto3
        except ImportError as exc:
            raise NormalizedArchiveError("boto3 is required.") from exc
        kwargs: Dict[str, Any] = {}
        if self._endpoint_url:
            kwargs["endpoint_url"] = self._endpoint_url
        if self._region_name:
            kwargs["region_name"] = self._region_name
        if self._aws_access_key_id and self._aws_secret_access_key:
            kwargs["aws_access_key_id"] = self._aws_access_key_id
            kwargs["aws_secret_access_key"] = self._aws_secret_access_key
        self._client = boto3.client("s3", **kwargs)
        return self._client

    def _normalize_period(self, period: str) -> str:
        return _normalize_period(period)

    def _parquet_key(self, period: str) -> str:
        return f"{self.prefix}{_normalize_period(period)}.parquet"

    def _manifest_key(self, period: str) -> str:
        return f"{self.prefix}{_normalize_period(period)}.json"

    def parquet_object_key(self, period: str) -> Optional[str]:
        return self._parquet_key(period)

    def manifest_object_key(self, period: str) -> Optional[str]:
        return self._manifest_key(period)

    def _object_exists(self, key: str) -> bool:
        client = self._get_client()
        try:
            client.head_object(Bucket=self.bucket, Key=key)
            return True
        except Exception as exc:
            if _is_not_found_exception(exc):
                return False
            raise NormalizedArchiveError(str(exc)) from exc

    def exists(self, period: str) -> bool:
        return self._object_exists(self._parquet_key(period)) and self._object_exists(
            self._manifest_key(period)
        )

    def is_incomplete(self, period: str) -> bool:
        p = self._object_exists(self._parquet_key(period))
        m = self._object_exists(self._manifest_key(period))
        return (p and not m) or (m and not p)

    def read_pair_components(self, period: str) -> Dict[str, Any]:
        norm_period = self._normalize_period(period)
        parquet_key = self._parquet_key(norm_period)
        manifest_key = self._manifest_key(norm_period)
        parquet_exists = self._object_exists(parquet_key)
        manifest_exists = self._object_exists(manifest_key)
        parquet_bytes = None
        manifest = None
        client = self._get_client()
        try:
            if parquet_exists:
                response = client.get_object(Bucket=self.bucket, Key=parquet_key)
                parquet_bytes = response["Body"].read()
            if manifest_exists:
                response = client.get_object(Bucket=self.bucket, Key=manifest_key)
                manifest = NormalizedArchiveManifest.from_dict(
                    json.loads(response["Body"].read().decode("utf-8"))
                )
        except Exception as exc:
            raise NormalizedArchiveError(str(exc)) from exc
        return {
            "parquet_exists": parquet_exists,
            "manifest_exists": manifest_exists,
            "parquet_bytes": parquet_bytes,
            "manifest": manifest,
        }

    def list(self) -> List[str]:
        client = self._get_client()
        periods = []
        try:
            paginator = client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=self.bucket, Prefix=self.prefix):
                for obj in page.get("Contents", []):
                    key = obj.get("Key", "")
                    if key.endswith(".json"):
                        filename = key[len(self.prefix):] if key.startswith(self.prefix) else key
                        period = filename[:-5]
                        if self._object_exists(self._parquet_key(period)):
                            periods.append(period)
        except Exception as exc:
            raise NormalizedArchiveError(str(exc)) from exc
        periods.sort()
        return periods

    def get_parquet(self, period: str) -> bytes:
        if self.is_incomplete(period):
            raise NormalizedArchiveIntegrityError(
                f"Incomplete normalized archive pair for period '{period}'."
            )
        if not self.exists(period):
            raise NormalizedArchiveNotFoundError(
                f"Normalized archive for period '{period}' does not exist."
            )
        client = self._get_client()
        key = self._parquet_key(period)
        try:
            resp = client.get_object(Bucket=self.bucket, Key=key)
            return resp["Body"].read()
        except Exception as exc:
            if _is_not_found_exception(exc):
                raise NormalizedArchiveNotFoundError(str(exc)) from exc
            raise NormalizedArchiveError(str(exc)) from exc

    def get_manifest(self, period: str) -> NormalizedArchiveManifest:
        if self.is_incomplete(period):
            raise NormalizedArchiveIntegrityError(
                f"Incomplete normalized archive pair for period '{period}'."
            )
        if not self.exists(period):
            raise NormalizedArchiveNotFoundError(
                f"Normalized manifest for period '{period}' does not exist."
            )
        client = self._get_client()
        key = self._manifest_key(period)
        try:
            resp = client.get_object(Bucket=self.bucket, Key=key)
            data = json.loads(resp["Body"].read().decode("utf-8"))
            return NormalizedArchiveManifest.from_dict(data)
        except Exception as exc:
            if _is_not_found_exception(exc):
                raise NormalizedArchiveNotFoundError(str(exc)) from exc
            raise NormalizedArchiveError(str(exc)) from exc

    def put(
        self,
        period: str,
        parquet_bytes: bytes,
        manifest: NormalizedArchiveManifest,
    ) -> NormalizedArchiveManifest:
        norm_period = _normalize_period(period)
        parquet_key = self._parquet_key(norm_period)
        manifest_key = self._manifest_key(norm_period)

        calc_sha = _sha256_bytes(parquet_bytes)
        calc_size = len(parquet_bytes)

        parquet_exists = self._object_exists(parquet_key)
        manifest_exists = self._object_exists(manifest_key)

        # Detect one-sided (partial) object state before any idempotency handling.
        if parquet_exists != manifest_exists:
            raise NormalizedArchiveIntegrityError(
                f"Incomplete normalized archive pair for period '{norm_period}'."
            )

        _incoming_dict = manifest.to_dict()
        _incoming_dict["parquet_object_key"] = parquet_key
        _incoming_dict["parquet_sha256"] = calc_sha
        _incoming_dict["parquet_size_bytes"] = calc_size
        incoming = NormalizedArchiveManifest.from_dict(_incoming_dict)

        # Conflict checks
        if parquet_exists:
            client = self._get_client()
            try:
                existing_obj = client.get_object(Bucket=self.bucket, Key=parquet_key)
                existing_bytes = existing_obj["Body"].read()
            except Exception as exc:
                raise NormalizedArchiveError(str(exc)) from exc
            existing_sha = _sha256_bytes(existing_bytes)
            if existing_sha != calc_sha:
                raise NormalizedArchiveExistsError(
                    f"Normalized parquet for period '{norm_period}' already exists "
                    f"with different SHA-256 ({existing_sha} vs {calc_sha})."
                )

        existing_manifest = None
        if manifest_exists:
            try:
                existing_manifest = self.get_manifest(norm_period)
            except Exception as exc:
                raise NormalizedArchiveError(str(exc)) from exc

        if existing_manifest is not None:
            if manifests_equivalent(existing_manifest, incoming):
                return existing_manifest
            raise NormalizedArchiveExistsError(
                f"Normalized manifest for period '{norm_period}' conflicts with incoming manifest."
            )

        # Stage locally first
        stage_dir = tempfile.mkdtemp(prefix="normalized_stage_")
        stage_path = os.path.join(stage_dir, f"{norm_period}.parquet")
        try:
            with open(stage_path, "wb") as f:
                f.write(parquet_bytes)
            staged_table = pq.read_table(stage_path)
            if staged_table.num_rows != incoming.row_count:
                raise NormalizedArchiveIntegrityError(
                    "Staged parquet row count does not match manifest."
                )
            if not staged_table.schema.equals(NORMALIZED_PARQUET_SCHEMA):
                raise NormalizedArchiveIntegrityError(
                    "Staged parquet schema does not match expected schema."
                )
        except NormalizedArchiveIntegrityError:
            raise
        except Exception as exc:
            raise NormalizedArchiveIntegrityError(f"Staged parquet validation failed: {exc}") from exc
        finally:
            try:
                os.remove(stage_path)
            except OSError:
                pass
            try:
                os.rmdir(stage_dir)
            except OSError:
                pass

        client = self._get_client()
        manifest_bytes = json.dumps(incoming.to_dict(), indent=2).encode("utf-8")

        # Upload parquet conditionally
        if not parquet_exists:
            try:
                client.put_object(
                    Bucket=self.bucket, Key=parquet_key, Body=parquet_bytes, IfNoneMatch="*"
                )
            except Exception as exc:
                exc_str = str(exc).lower()
                if "412" in exc_str or "preconditionfailed" in exc_str or "precondition failed" in exc_str:
                    try:
                        existing_obj = client.get_object(Bucket=self.bucket, Key=parquet_key)
                        existing_bytes = existing_obj["Body"].read()
                    except Exception as inner:
                        raise NormalizedArchiveError(str(inner)) from inner
                    if _sha256_bytes(existing_bytes) != calc_sha:
                        raise NormalizedArchiveExistsError(
                            f"Concurrent upload conflict for period '{norm_period}'."
                        ) from exc
                else:
                    raise NormalizedArchiveError(str(exc)) from exc

        # Upload manifest conditionally
        if not manifest_exists:
            try:
                client.put_object(
                    Bucket=self.bucket, Key=manifest_key, Body=manifest_bytes, IfNoneMatch="*"
                )
            except Exception as exc:
                exc_str = str(exc).lower()
                if "412" in exc_str or "preconditionfailed" in exc_str or "precondition failed" in exc_str:
                    try:
                        competing_obj = client.get_object(Bucket=self.bucket, Key=manifest_key)
                        competing_bytes = competing_obj["Body"].read()
                    except Exception as inner:
                        raise NormalizedArchiveError(str(inner)) from inner
                    competing_manifest = NormalizedArchiveManifest.from_dict(
                        json.loads(competing_bytes.decode("utf-8"))
                    )
                    if not manifests_equivalent(competing_manifest, incoming):
                        raise NormalizedArchiveExistsError(
                            f"Concurrent manifest conflict for period '{norm_period}'."
                        ) from exc
                    return competing_manifest
                else:
                    raise NormalizedArchiveError(str(exc)) from exc

        return incoming

def _convert_original_manifest(value, period):
    if isinstance(value, ArchiveMetadata):
        return value
    if isinstance(value, dict):
        try:
            return ArchiveMetadata.from_dict(value)
        except (TypeError, ValueError) as exc:
            raise NormalizedArchiveIntegrityError(
                f"Invalid original SEC manifest for period '{period}': {exc}"
            ) from exc
    raise NormalizedArchiveIntegrityError(
        f"Invalid original SEC manifest type for period '{period}'."
    )


def _resolve_original_normalized_manifest(period, **kwargs):
    om = None
    for key in (
        "source_manifest",
        "original_manifest",
        "original_sec_manifest",
        "sec_manifest",
        "source_sec_manifest",
    ):
        if key in kwargs and kwargs[key] is not None:
            om = kwargs[key]
            break
    if om is not None:
        return _convert_original_manifest(om, period)

    backend = None
    for key in (
        "source_archive_backend",
        "original_archive_backend",
        "archive_backend",
        "source_archive",
        "original_archive",
        "backend",
    ):
        if key in kwargs and kwargs[key] is not None:
            backend = kwargs[key]
            break
    if backend is not None:
        for method_name in ("metadata", "get_manifest", "get_metadata"):
            method = getattr(backend, method_name, None)
            if callable(method):
                try:
                    result = method(period)
                except Exception as exc:
                    raise NormalizedArchiveIntegrityError(
                        f"Original SEC manifest retrieval failed for period '{period}': {exc}"
                    ) from exc
                return _convert_original_manifest(result, period)
        raise NormalizedArchiveIntegrityError(
            f"Original source archive backend for period '{period}' cannot retrieve a manifest."
        )
    return None


def _is_precondition_failed(exc):
    try:
        from botocore.exceptions import ClientError

        if isinstance(exc, ClientError):
            error_code = str(exc.response.get("Error", {}).get("Code", ""))
            http_status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if error_code in {"PreconditionFailed", "412"} or http_status == 412:
                return True
            return False
    except ImportError:
        pass
    exc_str = str(exc).lower()
    return (
        "412" in exc_str
        or "preconditionfailed" in exc_str
        or "precondition failed" in exc_str
    )


def _verify_original_normalized_provenance(manifest, original_manifest, period):
    if original_manifest is None:
        raise NormalizedArchiveIntegrityError(
            f"Original SEC manifest is required for provenance verification for period '{period}'."
        )
    if not isinstance(original_manifest, ArchiveMetadata):
        raise NormalizedArchiveIntegrityError(
            f"Invalid original SEC manifest type for period '{period}'."
        )
    # Use the existing recovery contract for SEC source, status, period,
    # SHA-256, size, retrieved_at, and archive_path.
    try:
        validate_manifest_for_recovery(
            original_manifest,
            period,
            manifest.source_zip_sha256,
            manifest.source_zip_size_bytes,
        )
    except Exception as exc:
        raise NormalizedArchiveIntegrityError(str(exc)) from exc

    om_key = str(getattr(original_manifest, "archive_path", "") or "")
    if manifest.source_zip_object_key != om_key:
        raise NormalizedArchiveIntegrityError(
            f"Source ZIP object key mismatch for period '{period}'."
        )
    om_identity = str(
        getattr(original_manifest, "source_url", "")
        or getattr(original_manifest, "source_identity", "")
        or ""
    )
    if manifest.source_identity != om_identity:
        raise NormalizedArchiveIntegrityError(
            f"Source identity mismatch for period '{period}'."
        )


def _validate_expected_normalized_manifest(manifest, period, parquet_sha, parquet_size, parquet_key):
    if not isinstance(manifest, NormalizedArchiveManifest):
        raise NormalizedArchiveIntegrityError(
            f"Invalid normalized manifest type for period '{period}'."
        )
    if _normalize_period(manifest.period) != period:
        raise NormalizedArchiveIntegrityError(
            f"Normalized manifest period mismatch: {manifest.period} != {period}."
        )
    if manifest.manifest_format != NORMALIZED_MANIFEST_FORMAT:
        raise NormalizedArchiveIntegrityError(
            f"Unsupported normalized manifest format '{manifest.manifest_format}'."
        )
    if manifest.manifest_version != NORMALIZED_MANIFEST_VERSION:
        raise NormalizedArchiveIntegrityError(
            f"Unsupported normalized manifest version '{manifest.manifest_version}'."
        )
    if manifest.normalized_schema_version != NORMALIZED_SCHEMA_VERSION:
        raise NormalizedArchiveIntegrityError(
            f"Unsupported normalized schema version '{manifest.normalized_schema_version}'."
        )
    if manifest.parser_version != PARSER_VERSION:
        raise NormalizedArchiveIntegrityError(
            f"Unsupported parser version '{manifest.parser_version}'."
        )
    if manifest.source != "SEC":
        raise NormalizedArchiveIntegrityError(f"Invalid source '{manifest.source}'.")
    if manifest.parquet_compression != PARQUET_COMPRESSION:
        raise NormalizedArchiveIntegrityError(
            f"Invalid parquet compression '{manifest.parquet_compression}'."
        )
    if not manifest.record_identity_verified:
        raise NormalizedArchiveIntegrityError("Record identity verification did not pass.")
    if manifest.record_identity_verification != "passed":
        raise NormalizedArchiveIntegrityError(
            f"Invalid record identity verification status '{manifest.record_identity_verification}'."
        )
    if manifest.row_count <= 0:
        raise NormalizedArchiveIntegrityError("Invalid row_count.")
    if not manifest.created_at or not _is_iso_timestamp(manifest.created_at):
        raise NormalizedArchiveIntegrityError("Invalid created_at.")
    if manifest.schema_fields != list(NORMALIZED_PARQUET_SCHEMA.names):
        raise NormalizedArchiveIntegrityError(
            f"Normalized manifest schema_fields mismatch for period '{period}'."
        )
    if getattr(manifest, "fields", None) is not None and manifest.fields != manifest.schema_fields:
        raise NormalizedArchiveIntegrityError(
            f"Normalized manifest fields/schema_fields mismatch for period '{period}'."
        )
    if not str(manifest.parquet_sha256).strip():
        raise NormalizedArchiveIntegrityError("Missing parquet_sha256.")
    if str(manifest.parquet_sha256).lower() != str(parquet_sha).lower():
        raise NormalizedArchiveIntegrityError(
            f"Normalized parquet SHA-256 mismatch for period '{period}'."
        )
    if int(manifest.parquet_size_bytes) != int(parquet_size):
        raise NormalizedArchiveIntegrityError(
            f"Normalized parquet size mismatch for period '{period}'."
        )
    if int(manifest.parquet_size_bytes) <= 0:
        raise NormalizedArchiveIntegrityError("Invalid parquet_size_bytes.")
    key = str(manifest.parquet_object_key or "").strip()
    if key == "":
        # Blank generated key is populated by caller with canonical key.
        pass
    elif key != str(parquet_key).strip():
        raise NormalizedArchiveIntegrityError(
            f"Normalized parquet object key mismatch for period '{period}'."
        )


def _validate_normalized_manifest_for_recovery(manifest, period, parquet_sha, parquet_size):
    if _normalize_period(manifest.period) != period:
        raise NormalizedArchiveIntegrityError(
            f"Normalized manifest period mismatch: {manifest.period} != {period}."
        )
    if manifest.manifest_format != NORMALIZED_MANIFEST_FORMAT:
        raise NormalizedArchiveIntegrityError(
            f"Unsupported normalized manifest format '{manifest.manifest_format}'."
        )
    if manifest.manifest_version != NORMALIZED_MANIFEST_VERSION:
        raise NormalizedArchiveIntegrityError(
            f"Unsupported normalized manifest version '{manifest.manifest_version}'."
        )
    if manifest.normalized_schema_version != NORMALIZED_SCHEMA_VERSION:
        raise NormalizedArchiveIntegrityError(
            f"Unsupported normalized schema version '{manifest.normalized_schema_version}'."
        )
    if manifest.parser_version != PARSER_VERSION:
        raise NormalizedArchiveIntegrityError(
            f"Unsupported parser version '{manifest.parser_version}'."
        )
    if manifest.source != "SEC":
        raise NormalizedArchiveIntegrityError(f"Invalid source '{manifest.source}'.")
    if not manifest.record_identity_verified:
        raise NormalizedArchiveIntegrityError("Record identity verification did not pass.")
    if manifest.record_identity_verification != "passed":
        raise NormalizedArchiveIntegrityError(
            f"Invalid record identity verification status '{manifest.record_identity_verification}'."
        )
    if manifest.row_count <= 0:
        raise NormalizedArchiveIntegrityError("Invalid row_count.")
    if manifest.parquet_compression != PARQUET_COMPRESSION:
        raise NormalizedArchiveIntegrityError(
            f"Invalid parquet compression '{manifest.parquet_compression}'."
        )
    if not manifest.created_at or not _is_iso_timestamp(manifest.created_at):
        raise NormalizedArchiveIntegrityError("Invalid created_at.")
    if manifest.parquet_sha256.lower() != str(parquet_sha).lower():
        raise NormalizedArchiveIntegrityError(
            f"Normalized parquet SHA-256 mismatch for period '{period}'."
        )
    if manifest.parquet_size_bytes != int(parquet_size):
        raise NormalizedArchiveIntegrityError(
            f"Normalized parquet size mismatch for period '{period}'."
        )
    if manifest.schema_fields != list(NORMALIZED_PARQUET_SCHEMA.names):
        raise NormalizedArchiveIntegrityError(
            f"Normalized manifest schema_fields mismatch for period '{period}'."
        )
    if getattr(manifest, "fields", None) is not None and manifest.fields != manifest.schema_fields:
        raise NormalizedArchiveIntegrityError(
            f"Normalized manifest fields/schema_fields mismatch for period '{period}'."
        )
    if not manifest.parquet_object_key.strip():
        raise NormalizedArchiveIntegrityError("Invalid parquet_object_key.")


def _validate_normalized_parquet_bytes_for_recovery(parquet_bytes, manifest):
    try:
        table = pq.read_table(io.BytesIO(parquet_bytes))
    except Exception as exc:
        raise NormalizedArchiveIntegrityError(
            f"Corrupt normalized parquet: {exc}"
        ) from exc
    if table.num_rows != manifest.row_count:
        raise NormalizedArchiveIntegrityError(
            f"Normalized parquet row count mismatch: {table.num_rows} != {manifest.row_count}."
        )
    if not table.schema.equals(NORMALIZED_PARQUET_SCHEMA):
        raise NormalizedArchiveIntegrityError("Normalized parquet schema mismatch.")
    hashes = [r.get("record_hash") for r in table.to_pylist()]
    if any(not h for h in hashes):
        raise NormalizedArchiveIntegrityError("Missing record_hash in normalized parquet.")
    if len(hashes) != len(set(hashes)):
        raise NormalizedArchiveIntegrityError("Duplicate record identity in normalized parquet.")


def _s3_normalized_recover(
    self,
    period,
    parquet_bytes=None,
    manifest=None,
    *args,
    **kwargs,
):
    # Flexible argument handling.
    if parquet_bytes is None and len(args) > 0:
        parquet_bytes = args[0]
        args = args[1:]
    if manifest is None and len(args) > 0:
        manifest = args[0]
        args = args[1:]
    if parquet_bytes is None:
        for key in ("parquet", "parquet_bytes_input", "parquet_data", "bytes"):
            if key in kwargs and kwargs[key] is not None:
                parquet_bytes = kwargs.pop(key)
                break
    if manifest is None:
        for key in (
            "manifest",
            "normalized_manifest",
            "expected_manifest",
            "expected_normalized_manifest",
            "manifest_input",
        ):
            if key in kwargs and kwargs[key] is not None:
                manifest = kwargs.pop(key)
                break

    norm_period = self._normalize_period(period)
    parquet_key = self._parquet_key(norm_period)
    manifest_key = self._manifest_key(norm_period)

    original_manifest = _resolve_original_normalized_manifest(norm_period, **kwargs)
    if original_manifest is None:
        raise NormalizedArchiveIntegrityError(
            f"Original SEC manifest is required for recovery of period '{norm_period}'."
        )

    with self._publish_lock:
        # Read existing objects directly (pair checks bypassed for recovery).
        existing_parquet_bytes = None
        if self._object_exists(parquet_key):
            client = self._get_client()
            try:
                resp = client.get_object(Bucket=self.bucket, Key=parquet_key)
                existing_parquet_bytes = resp["Body"].read()
            except Exception as exc:
                raise NormalizedArchiveError(str(exc)) from exc
        existing_manifest_obj = None
        if self._object_exists(manifest_key):
            client = self._get_client()
            try:
                resp = client.get_object(Bucket=self.bucket, Key=manifest_key)
                data = json.loads(resp["Body"].read().decode("utf-8"))
                existing_manifest_obj = NormalizedArchiveManifest.from_dict(data)
            except Exception as exc:
                raise NormalizedArchiveError(str(exc)) from exc

        if parquet_bytes is None:
            if existing_parquet_bytes is None:
                raise NormalizedArchiveError(
                    f"parquet_bytes is required for recovery of period '{norm_period}'."
                )
            parquet_bytes = existing_parquet_bytes
        parquet_bytes = bytes(parquet_bytes)
        calc_sha = _sha256_bytes(parquet_bytes)
        calc_size = len(parquet_bytes)

        if manifest is None:
            if existing_manifest_obj is None:
                raise NormalizedArchiveError(
                    f"manifest is required for recovery of period '{norm_period}'."
                )
            manifest = existing_manifest_obj
        if isinstance(manifest, dict):
            manifest = NormalizedArchiveManifest.from_dict(manifest)

        # Validate the caller's expected manifest before modifying any field.
        _validate_expected_normalized_manifest(
            manifest, norm_period, calc_sha, calc_size, parquet_key
        )

        # Prepare incoming manifest with actual parquet identity. A blank
        # generated key is populated with the canonical backend key; a
        # nonblank key has already been validated for equality.
        incoming_dict = manifest.to_dict()
        if not str(incoming_dict.get("parquet_object_key", "")).strip():
            incoming_dict["parquet_object_key"] = parquet_key
        else:
            incoming_dict["parquet_object_key"] = str(
                incoming_dict.get("parquet_object_key")
            ).strip()
        incoming_dict["parquet_sha256"] = calc_sha
        incoming_dict["parquet_size_bytes"] = calc_size
        incoming = NormalizedArchiveManifest.from_dict(incoming_dict)

        # Validate normalized manifest fields.
        _validate_normalized_manifest_for_recovery(incoming, norm_period, calc_sha, calc_size)
        # Validate parquet bytes structure.
        _validate_normalized_parquet_bytes_for_recovery(parquet_bytes, incoming)
        # Verify original SEC provenance (mandatory).
        _verify_original_normalized_provenance(incoming, original_manifest, norm_period)

        # Existing parquet validation/conflict.
        if existing_parquet_bytes is not None:
            existing_sha = _sha256_bytes(existing_parquet_bytes)
            existing_size = len(existing_parquet_bytes)
            if existing_sha != calc_sha or existing_size != calc_size:
                raise NormalizedArchiveExistsError(
                    f"Normalized parquet for period '{norm_period}' already exists "
                    f"with different SHA-256/size ({existing_sha}/{existing_size} vs {calc_sha}/{calc_size})."
                )
            _validate_normalized_parquet_bytes_for_recovery(existing_parquet_bytes, incoming)

        # Existing manifest validation/conflict.
        if existing_manifest_obj is not None:
            if not manifests_equivalent(existing_manifest_obj, incoming):
                raise NormalizedArchiveExistsError(
                    f"Normalized manifest for period '{norm_period}' conflicts with incoming manifest."
                )
            _verify_original_normalized_provenance(existing_manifest_obj, original_manifest, norm_period)

        client = self._get_client()
        parquet_exists = existing_parquet_bytes is not None
        manifest_exists = existing_manifest_obj is not None

        # Publish only missing parquet.
        if not parquet_exists:
            try:
                client.put_object(
                    Bucket=self.bucket, Key=parquet_key, Body=parquet_bytes, IfNoneMatch="*"
                )
            except Exception as exc:
                if _is_precondition_failed(exc):
                    try:
                        competing_obj = client.get_object(Bucket=self.bucket, Key=parquet_key)
                        competing_bytes = competing_obj["Body"].read()
                    except Exception as inner:
                        raise NormalizedArchiveError(str(inner)) from inner
                    competing_sha = _sha256_bytes(competing_bytes)
                    competing_size = len(competing_bytes)
                    if competing_sha != calc_sha or competing_size != calc_size:
                        raise NormalizedArchiveExistsError(
                            f"Concurrent parquet upload conflict for period '{norm_period}'."
                        ) from exc
                    _validate_normalized_parquet_bytes_for_recovery(competing_bytes, incoming)
                    parquet_exists = True
                    existing_parquet_bytes = competing_bytes
                else:
                    raise NormalizedArchiveError(str(exc)) from exc

        # Publish only missing manifest.
        if not manifest_exists:
            manifest_bytes = json.dumps(incoming.to_dict(), indent=2).encode("utf-8")
            try:
                client.put_object(
                    Bucket=self.bucket, Key=manifest_key, Body=manifest_bytes, IfNoneMatch="*"
                )
            except Exception as exc:
                if _is_precondition_failed(exc):
                    try:
                        competing_obj = client.get_object(Bucket=self.bucket, Key=manifest_key)
                        competing_bytes = competing_obj["Body"].read()
                    except Exception as inner:
                        raise NormalizedArchiveError(str(inner)) from inner
                    try:
                        competing_manifest = NormalizedArchiveManifest.from_dict(
                            json.loads(competing_bytes.decode("utf-8"))
                        )
                    except Exception as inner:
                        raise NormalizedArchiveError(str(inner)) from inner
                    if not manifests_equivalent(competing_manifest, incoming):
                        raise NormalizedArchiveExistsError(
                            f"Concurrent manifest upload conflict for period '{norm_period}'."
                        ) from exc
                    manifest_exists = True
                    existing_manifest_obj = competing_manifest
                else:
                    raise NormalizedArchiveError(str(exc)) from exc

        # Re-read and validate completed pair.
        final_parquet_bytes = self.get_parquet(norm_period)
        final_manifest = self.get_manifest(norm_period)
        if self.is_incomplete(norm_period):
            raise NormalizedArchiveIntegrityError(
                f"Incomplete normalized archive pair for period '{norm_period}'."
            )
        if _sha256_bytes(final_parquet_bytes).lower() != str(final_manifest.parquet_sha256).lower():
            raise NormalizedArchiveIntegrityError(
                f"Normalized parquet SHA-256 mismatch for period '{norm_period}'."
            )
        if len(final_parquet_bytes) != final_manifest.parquet_size_bytes:
            raise NormalizedArchiveIntegrityError(
                f"Normalized parquet size mismatch for period '{norm_period}'."
            )
        _validate_normalized_parquet_bytes_for_recovery(final_parquet_bytes, final_manifest)
        _verify_original_normalized_provenance(final_manifest, original_manifest, norm_period)

        # If original manifest available, run full verified payload validation.
        if original_manifest is not None:
            load_verified_normalized_archive_payload(
                self,
                norm_period,
                source_manifest=original_manifest,
                normalized_schema_version=NORMALIZED_SCHEMA_VERSION,
            )

        return final_manifest


# Attach recovery method and aliases to S3NormalizedArchive.
S3NormalizedArchive.recover = _s3_normalized_recover
S3NormalizedArchive.recover_period = _s3_normalized_recover
S3NormalizedArchive.recover_incomplete_archive = _s3_normalized_recover
S3NormalizedArchive.recover_incomplete = _s3_normalized_recover
S3NormalizedArchive.repair = _s3_normalized_recover
S3NormalizedArchive.repair_period = _s3_normalized_recover
S3NormalizedArchive.recover_normalized_archive = _s3_normalized_recover


def _filesystem_normalized_recover(
    self,
    period,
    parquet_bytes=None,
    manifest=None,
    *args,
    **kwargs,
):
    """Recover one missing side of a local normalized pair without overwriting."""
    if parquet_bytes is None and args:
        parquet_bytes = args[0]
        args = args[1:]
    if manifest is None and args:
        manifest = args[0]
        args = args[1:]
    if parquet_bytes is None:
        for key in ("parquet", "parquet_bytes_input", "parquet_data", "bytes"):
            if kwargs.get(key) is not None:
                parquet_bytes = kwargs.pop(key)
                break
    if manifest is None:
        for key in (
            "manifest",
            "normalized_manifest",
            "expected_manifest",
            "expected_normalized_manifest",
            "manifest_input",
        ):
            if kwargs.get(key) is not None:
                manifest = kwargs.pop(key)
                break

    norm_period = self._normalize_period(period)
    original_manifest = _resolve_original_normalized_manifest(norm_period, **kwargs)
    if original_manifest is None:
        raise NormalizedArchiveIntegrityError(
            f"Original SEC manifest is required for recovery of period '{norm_period}'."
        )

    parquet_key = self._parquet_key(norm_period) if hasattr(self, "_parquet_key") else self.parquet_object_key(norm_period)
    with self._publish_lock:
        current = self.read_pair_components(norm_period)
        existing_parquet = current["parquet_bytes"]
        existing_manifest = current["manifest"]
        if existing_parquet is None and existing_manifest is None:
            raise NormalizedArchiveIntegrityError(
                f"No normalized object exists for recovery of period '{norm_period}'."
            )
        if parquet_bytes is None:
            if existing_parquet is None:
                raise NormalizedArchiveError(
                    f"parquet_bytes is required for recovery of period '{norm_period}'."
                )
            parquet_bytes = existing_parquet
        parquet_bytes = bytes(parquet_bytes)
        calc_sha = _sha256_bytes(parquet_bytes)
        calc_size = len(parquet_bytes)
        if manifest is None:
            if existing_manifest is None:
                raise NormalizedArchiveError(
                    f"manifest is required for recovery of period '{norm_period}'."
                )
            manifest = existing_manifest
        if isinstance(manifest, dict):
            manifest = NormalizedArchiveManifest.from_dict(manifest)
        _validate_expected_normalized_manifest(
            manifest, norm_period, calc_sha, calc_size, parquet_key
        )
        incoming_dict = manifest.to_dict()
        if not str(incoming_dict.get("parquet_object_key", "")).strip():
            incoming_dict["parquet_object_key"] = parquet_key
        incoming_dict["parquet_sha256"] = calc_sha
        incoming_dict["parquet_size_bytes"] = calc_size
        incoming = NormalizedArchiveManifest.from_dict(incoming_dict)
        _validate_normalized_manifest_for_recovery(incoming, norm_period, calc_sha, calc_size)
        _validate_normalized_parquet_bytes_for_recovery(parquet_bytes, incoming)
        _verify_original_normalized_provenance(incoming, original_manifest, norm_period)

        if existing_parquet is not None:
            if (
                _sha256_bytes(existing_parquet) != calc_sha
                or len(existing_parquet) != calc_size
            ):
                raise NormalizedArchiveExistsError(
                    f"Normalized parquet for period '{norm_period}' conflicts with incoming bytes."
                )
            _validate_normalized_parquet_bytes_for_recovery(existing_parquet, incoming)
        if existing_manifest is not None:
            if not manifests_equivalent(existing_manifest, incoming):
                raise NormalizedArchiveExistsError(
                    f"Normalized manifest for period '{norm_period}' conflicts with incoming manifest."
                )
            _verify_original_normalized_provenance(existing_manifest, original_manifest, norm_period)

        parquet_path = self._parquet_path(norm_period)
        manifest_path = self._manifest_path(norm_period)
        stage_dir = tempfile.mkdtemp(prefix="normalized_recover_", dir=self.base_path)
        stage_parquet = os.path.join(stage_dir, f"{norm_period}.parquet")
        stage_manifest = os.path.join(stage_dir, f"{norm_period}.json")
        try:
            if existing_parquet is None:
                with open(stage_parquet, "wb") as handle:
                    handle.write(parquet_bytes)
                try:
                    os.link(stage_parquet, parquet_path)
                except FileExistsError:
                    with open(parquet_path, "rb") as handle:
                        competing = handle.read()
                    if _sha256_bytes(competing) != calc_sha or len(competing) != calc_size:
                        raise NormalizedArchiveExistsError(
                            f"Concurrent parquet recovery conflict for period '{norm_period}'."
                        )
            if existing_manifest is None:
                with open(stage_manifest, "w", encoding="utf-8") as handle:
                    json.dump(incoming.to_dict(), handle, indent=2)
                try:
                    os.link(stage_manifest, manifest_path)
                except FileExistsError:
                    with open(manifest_path, "r", encoding="utf-8") as handle:
                        competing_manifest = NormalizedArchiveManifest.from_dict(json.load(handle))
                    if not manifests_equivalent(competing_manifest, incoming):
                        raise NormalizedArchiveExistsError(
                            f"Concurrent manifest recovery conflict for period '{norm_period}'."
                        )
        finally:
            for path in (stage_parquet, stage_manifest):
                try:
                    if os.path.exists(path):
                        os.remove(path)
                except OSError:
                    pass
            try:
                os.rmdir(stage_dir)
            except OSError:
                pass

        final_manifest, _, _ = load_verified_normalized_archive_payload(
            self,
            norm_period,
            source_manifest=original_manifest,
            normalized_schema_version=NORMALIZED_SCHEMA_VERSION,
        )
        return final_manifest


FilesystemNormalizedArchive.recover = _filesystem_normalized_recover
FilesystemNormalizedArchive.recover_period = _filesystem_normalized_recover
FilesystemNormalizedArchive.recover_incomplete = _filesystem_normalized_recover


def get_archive_backend_normalized(
    backend_type: str = "filesystem",
    archive_path: str = "data/normalized_archive",
    environment: str | None = None,
    **kwargs: Any,
) -> NormalizedArchiveInterface:
    b_type = (backend_type or "filesystem").strip().lower()
    env = (environment or "").strip().lower()
    if env in {"production", "staging"} and b_type == "filesystem":
        from config.environment import EnvironmentConfigurationError

        raise EnvironmentConfigurationError(
            f"Normalized archive backend 'filesystem' is prohibited in '{env}' environment."
        )
    if b_type == "filesystem":
        return FilesystemNormalizedArchive(base_path=archive_path)
    if b_type in ("s3", "r2", "object_storage", "objectstorage", "s3_compat"):
        return S3NormalizedArchive(**kwargs)
    raise ValueError(f"Unsupported normalized archive backend type: '{backend_type}'")


def load_verified_normalized_archive_payload(
    normalized_archive: Any,
    period: str,
    *,
    normalized_schema_version: str = NORMALIZED_SCHEMA_VERSION,
    source_archive_backend: Any = None,
    original_archive_backend: Any = None,
    archive_backend: Any = None,
    source_manifest: Any = None,
    original_manifest: Any = None,
    **kwargs: Any,
) -> Tuple[NormalizedArchiveManifest, bytes, List[NormalizedBulkTransaction]]:
    """Retrieve and verify a normalized Parquet archive.

    Verifies manifest format/version, source linkage, parquet checksum/size,
    schema version, row count, and record identity. Returns
    (manifest, parquet_bytes, records).
    """
    norm_period = _normalize_period(period)
    try:
        manifest = normalized_archive.get_manifest(norm_period)
        parquet_bytes = normalized_archive.get_parquet(norm_period)
    except Exception as exc:
        raise NormalizedArchiveIntegrityError(
            f"Normalized archive retrieval failed for period '{norm_period}': {exc}"
        ) from exc

    if not isinstance(parquet_bytes, (bytes, bytearray)):
        raise NormalizedArchiveIntegrityError(
            f"Normalized archive retrieval failed for period '{norm_period}': bad bytes."
        )
    parquet_bytes = bytes(parquet_bytes)

    # Resolve original SEC manifest for provenance verification. Dicts are
    # converted through the strict ArchiveMetadata parser.
    try:
        _original_manifest = _resolve_original_normalized_manifest(
            norm_period,
            source_manifest=source_manifest,
            original_manifest=original_manifest,
            source_archive_backend=source_archive_backend,
            original_archive_backend=original_archive_backend,
            archive_backend=archive_backend,
            **kwargs,
        )
    except NormalizedArchiveIntegrityError:
        raise
    except Exception as exc:
        raise NormalizedArchiveIntegrityError(
            f"Original SEC manifest resolution failed for period '{norm_period}': {exc}"
        ) from exc
    if _original_manifest is None:
        raise NormalizedArchiveIntegrityError(
            f"Original SEC manifest is required for provenance verification for period '{norm_period}'."
        )

    # Manifest format/version
    if manifest.manifest_format != NORMALIZED_MANIFEST_FORMAT:
        raise NormalizedArchiveIntegrityError(
            f"Unsupported normalized manifest format '{manifest.manifest_format}'."
        )
    if manifest.manifest_version != NORMALIZED_MANIFEST_VERSION:
        raise NormalizedArchiveIntegrityError(
            f"Unsupported normalized manifest version '{manifest.manifest_version}'."
        )
    if manifest.normalized_schema_version != normalized_schema_version:
        raise NormalizedArchiveIntegrityError(
            f"Unsupported normalized schema version '{manifest.normalized_schema_version}'."
        )
    if manifest.parser_version != PARSER_VERSION:
        raise NormalizedArchiveIntegrityError(
            f"Unsupported parser version '{manifest.parser_version}'."
        )
    if manifest.source != "SEC":
        raise NormalizedArchiveIntegrityError(
            f"Invalid source '{manifest.source}'."
        )
    if not manifest.record_identity_verified:
        raise NormalizedArchiveIntegrityError(
            "Record identity verification did not pass."
        )
    if manifest.record_identity_verification != "passed":
        raise NormalizedArchiveIntegrityError(
            f"Invalid record identity verification status '{manifest.record_identity_verification}'."
        )
    if manifest.row_count <= 0:
        raise NormalizedArchiveIntegrityError("Invalid row_count.")
    if manifest.parquet_compression != PARQUET_COMPRESSION:
        raise NormalizedArchiveIntegrityError(
            f"Invalid parquet compression '{manifest.parquet_compression}'."
        )
    if not manifest.created_at or not _is_iso_timestamp(manifest.created_at):
        raise NormalizedArchiveIntegrityError("Invalid created_at.")

    # Source period linkage
    if _normalize_period(manifest.period) != norm_period:
        raise NormalizedArchiveIntegrityError(
            f"Normalized manifest period mismatch: {manifest.period} != {norm_period}."
        )

    # Verify provenance against original SEC manifest (mandatory).
    om = _original_manifest
    if not isinstance(om, ArchiveMetadata):
        try:
            om = ArchiveMetadata.from_dict(om) if isinstance(om, dict) else om
        except Exception as exc:
            raise NormalizedArchiveIntegrityError(
                f"Invalid original SEC manifest for period '{norm_period}': {exc}"
            ) from exc
        _original_manifest = om
    try:
        validate_manifest_for_recovery(
            om,
            norm_period,
            manifest.source_zip_sha256,
            manifest.source_zip_size_bytes,
        )
    except Exception as exc:
        raise NormalizedArchiveIntegrityError(
            f"Original SEC manifest validation failed for period '{norm_period}': {exc}"
        ) from exc
    om_key = str(getattr(om, "archive_path", "") or "")
    if manifest.source_zip_object_key != om_key:
        raise NormalizedArchiveIntegrityError(
            f"Source ZIP object key mismatch for period '{norm_period}'."
        )
    om_identity = str(getattr(om, "source_url", "") or getattr(om, "source_identity", "") or "")
    if manifest.source_identity != om_identity:
        raise NormalizedArchiveIntegrityError(
            f"Source identity mismatch for period '{norm_period}'."
        )

    # Parquet checksum & size
    actual_sha = _sha256_bytes(parquet_bytes)
    if manifest.parquet_sha256 and manifest.parquet_sha256.lower() != actual_sha:
        raise NormalizedArchiveIntegrityError(
            f"Normalized parquet SHA-256 mismatch for period '{norm_period}'."
        )
    if manifest.parquet_size_bytes and manifest.parquet_size_bytes != len(parquet_bytes):
        raise NormalizedArchiveIntegrityError(
            f"Normalized parquet size mismatch for period '{norm_period}'."
        )

    # Read parquet
    try:
        table = pq.read_table(io.BytesIO(parquet_bytes))
    except Exception as exc:
        raise NormalizedArchiveIntegrityError(
            f"Corrupt normalized parquet for period '{norm_period}': {exc}"
        ) from exc

    if table.num_rows != manifest.row_count:
        raise NormalizedArchiveIntegrityError(
            f"Normalized parquet row count mismatch for period '{norm_period}': "
            f"{table.num_rows} != {manifest.row_count}."
        )

    # Full Arrow schema equality
    if not table.schema.equals(NORMALIZED_PARQUET_SCHEMA):
        raise NormalizedArchiveIntegrityError(
            f"Normalized parquet schema mismatch for period '{norm_period}'."
        )
    if manifest.schema_fields != list(NORMALIZED_PARQUET_SCHEMA.names):
        raise NormalizedArchiveIntegrityError(
            f"Normalized manifest schema_fields mismatch for period '{norm_period}'."
        )
    if getattr(manifest, "fields", None) is not None and manifest.fields != manifest.schema_fields:
        raise NormalizedArchiveIntegrityError(
            f"Normalized manifest fields/schema_fields mismatch for period '{norm_period}'."
        )
    canonical_parquet_key = normalized_archive.parquet_object_key(norm_period)
    if canonical_parquet_key is not None and str(manifest.parquet_object_key).strip() != str(canonical_parquet_key).strip():
        raise NormalizedArchiveIntegrityError(
            f"Normalized parquet object key mismatch for period '{norm_period}'."
        )
    if list(table.schema.names) != list(manifest.schema_fields):
        raise NormalizedArchiveIntegrityError(
            f"Normalized parquet schema fields mismatch for period '{norm_period}'."
        )

    records = _table_to_records(table, norm_period)

    # Record identity verification
    if any(not r.record_hash for r in records):
        raise NormalizedArchiveIntegrityError(
            f"Missing record_hash in normalized parquet for period '{norm_period}'."
        )
    hashes = [r.record_hash for r in records]
    if len(hashes) != len(set(hashes)):
        raise NormalizedArchiveIntegrityError(
            f"Duplicate record identity in normalized parquet for period '{norm_period}'."
        )
    if len(records) != manifest.row_count:
        raise NormalizedArchiveIntegrityError(
            f"Normalized record count mismatch for period '{norm_period}'."
        )

    return manifest, parquet_bytes, records


# Aliases for compatibility
NormalizedParquetArchive = FilesystemNormalizedArchive
NormalizedArchiveBackend = NormalizedArchiveInterface
load_verified_normalized_payload = load_verified_normalized_archive_payload
load_verified_parquet_payload = load_verified_normalized_archive_payload
export_normalized_parquet = build_normalized_parquet


def export_period_to_normalized_archive(
    period: str,
    zip_bytes: bytes,
    source_manifest: Any,
    normalized_archive: Any,
    *,
    source_zip_object_key: str = "",
    source_zip_sha256: str = "",
    source_zip_size_bytes: int = 0,
    source_identity: str = "",
) -> NormalizedArchiveManifest:
    """Build and persist a normalized Parquet archive with idempotency/conflict handling."""
    parquet_bytes, manifest = build_normalized_parquet(
        period,
        zip_bytes,
        source_manifest,
        source_zip_object_key=source_zip_object_key,
        source_zip_sha256=source_zip_sha256,
        source_zip_size_bytes=source_zip_size_bytes,
        source_identity=source_identity,
    )

    # Fill parquet key from backend. Only a genuinely missing backend object is
    # recoverable here; integrity, incomplete-pair, and unexpected backend
    # failures propagate.
    try:
        manifest.parquet_object_key = normalized_archive.parquet_object_key(
            _normalize_period(period)
        ) or manifest.parquet_object_key
    except NormalizedArchiveNotFoundError:
        pass

    # Ensure incoming manifest has keys consistent with built parquet
    manifest.parquet_sha256 = _sha256_bytes(parquet_bytes)
    manifest.parquet_size_bytes = len(parquet_bytes)

    # Idempotency: if exists, verify complete manifest
    try:
        if normalized_archive.exists(_normalize_period(period)):
            existing_manifest = normalized_archive.get_manifest(_normalize_period(period))
            if manifests_equivalent(existing_manifest, manifest):
                return existing_manifest
            raise NormalizedArchiveExistsError(
                f"Normalized archive for period '{period}' exists with different content."
            )
    except NormalizedArchiveExistsError:
        raise
    except NormalizedArchiveNotFoundError:
        # Genuine not-found state: proceed to publication.
        pass

    return normalized_archive.put(_normalize_period(period), parquet_bytes, manifest)


def recover_normalized_parquet_archive(normalized_archive, period, parquet_bytes=None, manifest=None, **kwargs):
    return normalized_archive.recover(period, parquet_bytes, manifest, **kwargs)


def recover_normalized_archive(normalized_archive, period, parquet_bytes=None, manifest=None, **kwargs):
    return normalized_archive.recover(period, parquet_bytes, manifest, **kwargs)


def recover_period_normalized_archive(normalized_archive, period, parquet_bytes=None, manifest=None, **kwargs):
    return normalized_archive.recover(period, parquet_bytes, manifest, **kwargs)


def repair_normalized_parquet_archive(normalized_archive, period, parquet_bytes=None, manifest=None, **kwargs):
    return normalized_archive.recover(period, parquet_bytes, manifest, **kwargs)


__all__ = [
    "NORMALIZED_MANIFEST_FORMAT",
    "NORMALIZED_MANIFEST_VERSION",
    "NORMALIZED_PARQUET_SCHEMA",
    "NORMALIZED_PREFIX_DEFAULT",
    "NormalizedArchiveError",
    "NormalizedArchiveExistsError",
    "NormalizedArchiveIntegrityError",
    "NormalizedArchiveInterface",
    "NormalizedArchiveManifest",
    "NormalizedArchiveNotFoundError",
    "FilesystemNormalizedArchive",
    "S3NormalizedArchive",
    "get_archive_backend_normalized",
    "manifests_equivalent",
    "build_normalized_parquet",
    "export_period_to_normalized_archive",
    "load_verified_normalized_archive_payload",
    "load_verified_normalized_payload",
    "load_verified_parquet_payload",
    "export_normalized_parquet",
    "NormalizedParquetArchive",
    "NormalizedArchiveBackend",
]


# Historical export runner aliases are resolved lazily to avoid a circular
# import during package initialization. Import failures propagate.
def __getattr__(name: str):
    if name in {
        "run_normalized_archive_export",
        "build_normalized_archive_export_report",
        "build_normalized_export_report",
        "run_normalized_parquet_export",
        "run_historical_normalized_export",
        "export_normalized_archives",
        "export_historical_normalized_archives",
    }:
        from archive import normalized_export

        return getattr(normalized_export, name)
    raise AttributeError(name)
