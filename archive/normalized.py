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
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

import pyarrow as pa
import pyarrow.parquet as pq

from archive.interface import (
    ArchiveError,
    ArchiveExistsError,
    validate_manifest_for_recovery,
)
try:
    from archive.s3 import _is_not_found_exception
except Exception:  # pragma: no cover
    def _is_not_found_exception(exc):
        return False
from data.acquisition_state import AcquisitionStateManager
from data.sec_dataset_pipeline import (
    NormalizedBulkTransaction,
    normalize_bulk_record,
    parse_dataset_zip,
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

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        if not data.get("fields"):
            data["fields"] = list(data.get("schema_fields", []))
        if not data.get("schema_fields"):
            data["schema_fields"] = list(data.get("fields", []))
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
            "source_zip_object_key",
            "source_zip_sha256",
            "source_zip_size_bytes",
            "parser_version",
            "normalized_schema_version",
            "parquet_object_key",
            "parquet_sha256",
            "parquet_size_bytes",
            "row_count",
            "record_identity_verified",
            "record_identity_verification",
        ]
        for key in required:
            if key not in data:
                raise ValueError(f"Normalized manifest missing required field '{key}'.")
        fields_list = data.get("schema_fields", data.get("fields", []))
        if not isinstance(fields_list, list):
            raise ValueError("Normalized manifest field 'schema_fields' must be a list.")
        # validate sha256 formats
        import re as _re
        if not _re.fullmatch(r"[0-9a-f]{64}", str(data["source_zip_sha256"]).lower()):
            raise ValueError("Invalid source_zip_sha256.")
        if not _re.fullmatch(r"[0-9a-f]{64}", str(data["parquet_sha256"]).lower()):
            raise ValueError("Invalid parquet_sha256.")
        for size_key in ("source_zip_size_bytes", "parquet_size_bytes"):
            v = data[size_key]
            if isinstance(v, bool) or not isinstance(v, int) or v <= 0:
                raise ValueError(f"Invalid {size_key}.")
        if isinstance(data["row_count"], bool) or not isinstance(data["row_count"], int) or data["row_count"] < 0:
            raise ValueError("Invalid row_count.")
        if not isinstance(data["record_identity_verified"], bool):
            raise ValueError("Invalid record_identity_verified.")
        if str(data["source_zip_object_key"]).strip() == "":
            raise ValueError("Invalid source_zip_object_key.")
        if str(data["parquet_object_key"]).strip() == "":
            raise ValueError("Invalid parquet_object_key.")
        if str(data["period"]).strip() == "":
            raise ValueError("Invalid period.")
        return cls(
            period=str(data.get("period", "")),
            manifest_format=str(data.get("manifest_format", NORMALIZED_MANIFEST_FORMAT)),
            manifest_version=str(data.get("manifest_version", NORMALIZED_MANIFEST_VERSION)),
            source=str(data.get("source", "SEC")),
            source_identity=str(data.get("source_identity", data.get("source_url", ""))),
            source_zip_object_key=str(data.get("source_zip_object_key", data.get("source_zip_key", ""))),
            source_zip_sha256=str(data.get("source_zip_sha256", data.get("source_sha256", ""))),
            source_zip_size_bytes=int(data.get("source_zip_size_bytes", data.get("source_size_bytes", 0))),
            parser_version=str(data.get("parser_version", PARSER_VERSION)),
            normalized_schema_version=str(
                data.get("normalized_schema_version", data.get("schema_version", NORMALIZED_SCHEMA_VERSION))
            ),
            parquet_object_key=str(data.get("parquet_object_key", data.get("parquet_key", ""))),
            parquet_sha256=str(data.get("parquet_sha256", data.get("parquet_checksum", ""))),
            parquet_size_bytes=int(data.get("parquet_size_bytes", data.get("parquet_size", 0))),
            parquet_compression=str(data.get("parquet_compression", data.get("compression", PARQUET_COMPRESSION))),
            row_count=int(data.get("row_count", 0)),
            schema_fields=[str(x) for x in fields_list],
            fields=[str(x) for x in fields_list],
            record_identity_verified=bool(data.get("record_identity_verified", True)),
            record_identity_verification=str(data.get("record_identity_verification", "passed")),
            created_at=str(data.get("created_at", data.get("retrieved_at", ""))),
        )


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _normalize_period(period: str) -> str:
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

    # Manifest linkage
    src_url = source_identity
    if src_url == "" and source_manifest is not None:
        src_url = getattr(source_manifest, "source_url", "") or getattr(
            source_manifest, "source_identity", ""
        )
    if source_zip_object_key == "" and source_manifest is not None:
        source_zip_object_key = getattr(source_manifest, "archive_path", "") or ""

    # Parse + normalize
    raw_records = list(parse_dataset_zip(zip_bytes, source_url=src_url))
    if not raw_records:
        raise NormalizedArchiveIntegrityError(
            f"No records parsed from source ZIP for period '{norm_period}'."
        )

    normalized: List[NormalizedBulkTransaction] = []
    invalid_count = 0
    for raw in raw_records:
        norm_tx = normalize_bulk_record(raw)
        norm_tx.source_period = norm_period
        val = validate_bulk_record(norm_tx)
        if not val.is_valid:
            invalid_count += 1
            continue
        normalized.append(norm_tx)

    if invalid_count > 0:
        raise NormalizedArchiveIntegrityError(
            f"Period '{norm_period}': {invalid_count} invalid records; refusing incomplete export."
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

    if len(normalized) != len(raw_records):
        raise NormalizedArchiveIntegrityError(
            f"Record count mismatch for period '{norm_period}': "
            f"parsed {len(raw_records)}, normalized {len(normalized)}."
        )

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


class FilesystemNormalizedArchive(NormalizedArchiveInterface):
    """Local filesystem backend for normalized Parquet archives."""

    def __init__(self, base_path: str = "data/normalized_archive") -> None:
        self.base_path = os.path.abspath(base_path)
        os.makedirs(self.base_path, exist_ok=True)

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
        if not self.exists(period):
            raise NormalizedArchiveNotFoundError(
                f"Normalized archive for period '{period}' does not exist."
            )
        with open(self._parquet_path(period), "rb") as f:
            return f.read()

    def get_manifest(self, period: str) -> NormalizedArchiveManifest:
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

        parquet_exists = os.path.exists(parquet_path)
        manifest_exists = os.path.exists(manifest_path)

        calc_sha = _sha256_bytes(parquet_bytes)
        calc_size = len(parquet_bytes)

        # Idempotency / conflict on parquet
        if parquet_exists:
            with open(parquet_path, "rb") as f:
                existing_bytes = f.read()
            existing_sha = _sha256_bytes(existing_bytes)
            if existing_sha != calc_sha:
                raise NormalizedArchiveExistsError(
                    f"Normalized parquet for period '{norm_period}' already exists "
                    f"with different SHA-256 ({existing_sha} vs {calc_sha})."
                )

        if manifest_exists:
            with open(manifest_path, "r", encoding="utf-8") as f:
                existing_manifest = NormalizedArchiveManifest.from_dict(json.load(f))
            if existing_manifest.parquet_sha256 and existing_manifest.parquet_sha256 != calc_sha:
                raise NormalizedArchiveExistsError(
                    f"Normalized manifest for period '{norm_period}' conflicts with incoming parquet."
                )

        # Stage locally first
        stage_dir = tempfile.mkdtemp(prefix="normalized_stage_", dir=self.base_path)
        stage_parquet = os.path.join(stage_dir, f"{norm_period}.parquet")
        with open(stage_parquet, "wb") as f:
            f.read() if False else None
        with open(stage_parquet, "wb") as f:
            f.write(parquet_bytes)
        # Validate staged file
        try:
            staged_table = pq.read_table(stage_parquet)
            if staged_table.num_rows != manifest.row_count:
                raise NormalizedArchiveIntegrityError(
                    "Staged parquet row count does not match manifest."
                )
        except Exception as exc:
            raise NormalizedArchiveIntegrityError(f"Staged parquet validation failed: {exc}") from exc

        # Write parquet
        with open(parquet_path, "wb") as f:
            f.write(parquet_bytes)

        # Prepare manifest with keys
        manifest.parquet_object_key = f"{norm_period}.parquet"
        manifest.parquet_sha256 = calc_sha
        manifest.parquet_size_bytes = calc_size
        if manifest.source_zip_object_key == "":
            manifest.source_zip_object_key = manifest.source_zip_object_key

        with open(manifest_path, "w", encoding="utf-8") as f:
            json.dump(manifest.to_dict(), f, indent=2)

        # Cleanup stage
        try:
            os.remove(stage_parquet)
            os.rmdir(stage_dir)
        except OSError:
            pass

        return manifest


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

        parquet_exists = self._object_exists(parquet_key)
        manifest_exists = self._object_exists(manifest_key)

        calc_sha = _sha256_bytes(parquet_bytes)
        calc_size = len(parquet_bytes)

        # Conflict check on existing parquet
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

        if manifest_exists:
            try:
                existing_manifest = self.get_manifest(norm_period)
            except Exception as exc:
                raise NormalizedArchiveError(str(exc)) from exc
            if existing_manifest.parquet_sha256 and existing_manifest.parquet_sha256 != calc_sha:
                raise NormalizedArchiveExistsError(
                    f"Normalized manifest for period '{norm_period}' conflicts with incoming parquet."
                )

        # Stage locally first
        stage_dir = tempfile.mkdtemp(prefix="normalized_stage_")
        stage_path = os.path.join(stage_dir, f"{norm_period}.parquet")
        with open(stage_path, "wb") as f:
            f.write(parquet_bytes)
        try:
            staged_table = pq.read_table(stage_path)
            if staged_table.num_rows != manifest.row_count:
                raise NormalizedArchiveIntegrityError(
                    "Staged parquet row count does not match manifest."
                )
        except NormalizedArchiveIntegrityError:
            raise
        except Exception as exc:
            raise NormalizedArchiveIntegrityError(
                f"Staged parquet validation failed: {exc}"
            ) from exc
        finally:
            try:
                os.remove(stage_path)
                os.rmdir(stage_dir)
            except OSError:
                pass

        client = self._get_client()

        # Upload parquet conditionally
        if not parquet_exists:
            try:
                client.put_object(
                    Bucket=self.bucket, Key=parquet_key, Body=parquet_bytes, IfNoneMatch="*"
                )
            except Exception as exc:
                exc_str = str(exc).lower()
                if "412" in exc_str or "preconditionfailed" in exc_str or "precondition failed" in exc_str:
                    # Concurrent winner; verify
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
        manifest.parquet_object_key = parquet_key
        manifest.parquet_sha256 = calc_sha
        manifest.parquet_size_bytes = calc_size
        manifest_bytes = json.dumps(manifest.to_dict(), indent=2).encode("utf-8")

        if not manifest_exists:
            try:
                client.put_object(
                    Bucket=self.bucket, Key=manifest_key, Body=manifest_bytes, IfNoneMatch="*"
                )
            except Exception as exc:
                exc_str = str(exc).lower()
                if "412" in exc_str or "preconditionfailed" in exc_str or "precondition failed" in exc_str:
                    # Verify competing manifest
                    try:
                        competing_obj = client.get_object(Bucket=self.bucket, Key=manifest_key)
                        competing_bytes = competing_obj["Body"].read()
                    except Exception as inner:
                        raise NormalizedArchiveError(str(inner)) from inner
                    competing_manifest = NormalizedArchiveManifest.from_dict(
                        json.loads(competing_bytes.decode("utf-8"))
                    )
                    if competing_manifest.parquet_sha256 != calc_sha:
                        raise NormalizedArchiveExistsError(
                            f"Concurrent manifest conflict for period '{norm_period}'."
                        ) from exc
                    return competing_manifest
                else:
                    raise NormalizedArchiveError(str(exc)) from exc

        return manifest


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
    if manifest.row_count < 0:
        raise NormalizedArchiveIntegrityError("Invalid row_count.")

    # Source period linkage
    if _normalize_period(manifest.period) != norm_period:
        raise NormalizedArchiveIntegrityError(
            f"Normalized manifest period mismatch: {manifest.period} != {norm_period}."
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
    if manifest.schema_fields:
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

    # Fill parquet key from backend
    try:
        manifest.parquet_object_key = normalized_archive.parquet_object_key(
            _normalize_period(period)
        ) or manifest.parquet_object_key
    except Exception:
        pass

    # Idempotency: if exists and same checksum, return existing
    try:
        if normalized_archive.exists(_normalize_period(period)):
            existing_manifest = normalized_archive.get_manifest(_normalize_period(period))
            if existing_manifest.parquet_sha256 == manifest.parquet_sha256:
                return existing_manifest
            raise NormalizedArchiveExistsError(
                f"Normalized archive for period '{period}' exists with different content."
            )
    except NormalizedArchiveExistsError:
        raise
    except Exception:
        pass

    return normalized_archive.put(_normalize_period(period), parquet_bytes, manifest)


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
    "build_normalized_parquet",
    "export_period_to_normalized_archive",
    "load_verified_normalized_archive_payload",
    "load_verified_normalized_payload",
    "load_verified_parquet_payload",
    "export_normalized_parquet",
    "NormalizedParquetArchive",
    "NormalizedArchiveBackend",
]
