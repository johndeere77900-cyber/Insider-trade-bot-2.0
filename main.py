from __future__ import annotations

import sys

from application.agent_bootstrap import AgentBootstrap
from application.configuration import ApplicationConfiguration
from config.environment import (
    EnvironmentConfigurationError,
    load_environment,
)
from config.environment_validator import (
    EnvironmentValidationError,
    EnvironmentValidator,
)
from core.logging_config import configure_logging
from storage.repository import (
    ProvenanceChecksumMismatchError,
    ProvenanceChecksumMissingError,
    get_dataset_period_provenance_checksum,
)


def _verify_archive_integrity(archive_backend, period: str):
    """
    Verify that an immutable archive is present and internally consistent.

    Returns archive metadata only when the ZIP and manifest both exist, the
    manifest identity and required metadata are valid for the requested period,
    the manifest SHA-256 and size match the actual ZIP bytes, and the ZIP is
    structurally valid. Returns None when the archive (or either of its two
    components) is missing. Raises ArchiveError when the archive exists but is
    malformed or inconsistent, because an immutable archive must never be
    silently overwritten or trusted.
    """
    import hashlib
    import io
    import re
    import zipfile
    import zlib

    from archive import ArchiveError, ArchiveNotFoundError

    norm_period = str(period).strip().upper()

    if not archive_backend.exists(norm_period):
        return None

    try:
        meta = archive_backend.metadata(norm_period)
        zip_bytes = archive_backend.get(norm_period)
    except ArchiveNotFoundError:
        # One component disappeared between the existence check and the read.
        # Treat the archive as incomplete so the caller can reacquire it.
        return None
    except ArchiveError:
        raise
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        raise ArchiveError(
            f"Malformed archive manifest for period '{norm_period}': {exc}"
        ) from exc

    manifest_period = str(getattr(meta, "period", "") or "").strip().upper()
    if manifest_period != norm_period:
        raise ArchiveError(
            f"Archive manifest period mismatch for period '{norm_period}': "
            f"manifest records '{getattr(meta, 'period', '')}'. "
            "The immutable archive needs operator repair."
        )

    manifest_sha256 = str(getattr(meta, "sha256", "") or "").strip().lower()
    if not re.fullmatch(r"[0-9a-f]{64}", manifest_sha256):
        raise ArchiveError(
            f"Archive manifest for period '{norm_period}' has a missing or malformed "
            f"sha256 field ({getattr(meta, 'sha256', '')!r}). "
            "The immutable archive needs operator repair."
        )

    source = str(getattr(meta, "source", "") or "").strip()
    if source.upper() != "SEC":
        raise ArchiveError(
            f"Archive manifest for period '{norm_period}' has a missing or invalid "
            f"source field ({getattr(meta, 'source', '')!r}). "
            "The immutable archive needs operator repair."
        )

    validation_status = str(getattr(meta, "validation_status", "") or "").strip().lower()
    if validation_status != "validated":
        raise ArchiveError(
            f"Archive manifest for period '{norm_period}' has a missing or invalid "
            f"validation_status field ({getattr(meta, 'validation_status', '')!r}). "
            "The immutable archive needs operator repair."
        )

    retrieved_at = str(getattr(meta, "retrieved_at", "") or "").strip()
    if not retrieved_at:
        raise ArchiveError(
            f"Archive manifest for period '{norm_period}' is missing the required "
            "retrieved_at field. The immutable archive needs operator repair."
        )

    archive_path = str(getattr(meta, "archive_path", "") or "").strip()
    if not archive_path:
        raise ArchiveError(
            f"Archive manifest for period '{norm_period}' is missing the required "
            "archive_path field. The immutable archive needs operator repair."
        )

    file_size = getattr(meta, "file_size_bytes", None)
    if (
        not isinstance(file_size, int)
        or isinstance(file_size, bool)
        or file_size <= 0
        or file_size != len(zip_bytes)
    ):
        raise ArchiveError(
            f"Archive manifest size mismatch for period '{norm_period}': manifest records "
            f"{file_size!r} bytes but archive is {len(zip_bytes)} bytes. "
            "The immutable archive needs operator repair."
        )

    actual_sha256 = hashlib.sha256(zip_bytes).hexdigest()
    if actual_sha256 != manifest_sha256:
        raise ArchiveError(
            f"Archive checksum mismatch for period '{norm_period}': manifest records "
            f"{manifest_sha256} but archive bytes hash to {actual_sha256}. "
            "The immutable archive needs operator repair."
        )

    # The checksum can be valid for bytes that are not a usable ZIP. Validate the
    # ZIP structure and every entry checksum so malformed archives fail closed.
    try:
        with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
            if not zf.namelist():
                raise ArchiveError(
                    f"Archive ZIP for period '{norm_period}' is empty. "
                    "The immutable archive needs operator repair."
                )
            bad_entry = zf.testzip()
            if bad_entry is not None:
                raise ArchiveError(
                    f"Archive ZIP for period '{norm_period}' is corrupt at entry "
                    f"'{bad_entry}'. The immutable archive needs operator repair."
                )
    except ArchiveError:
        raise
    except (
        zipfile.BadZipFile,
        zipfile.LargeZipFile,
        zlib.error,
        EOFError,
        OSError,
        ValueError,
        RuntimeError,
        NotImplementedError,
    ) as exc:
        raise ArchiveError(
            f"Archive ZIP for period '{norm_period}' is not a structurally valid ZIP: "
            f"{exc}. The immutable archive needs operator repair."
        ) from exc

    return meta


def _flush_bulk_insider_batch(
    database_url: str,
    batch: list,
    *,
    store_raw_payload: bool | None = None,
    source_period: str | None = None,
) -> tuple[int, int]:
    """Shared flush for one normalized SEC insider-transaction batch.

    Both the full-batch and final-partial-batch paths in
    ``run_historical_acquisition`` use this helper so the authoritative
    ``source_period`` cannot drift between call sites. The explicit
    acquisition period is forwarded as the sole provenance source.
    """
    from storage.repository import store_bulk_insider_transactions

    return store_bulk_insider_transactions(
        database_url,
        batch,
        store_raw_payload=store_raw_payload,
        source_period=source_period,
    )


def _archive_catalog_pointers(archive_backend, period: str, meta):
    """Return explicit archive pointers and metadata for the Neon catalog.

    Keys come from the archive backend's own key conventions (for example
    ``sec-archives/2026-Q1.zip`` and ``sec-archives/2026-Q1.json``). The verified
    manifest archive_path is the fallback pointer for the ZIP object.
    """
    archive_key = None
    manifest_key = None

    zip_getter = getattr(archive_backend, "zip_object_key", None)
    if callable(zip_getter):
        archive_key = zip_getter(period)

    manifest_getter = getattr(archive_backend, "manifest_object_key", None)
    if callable(manifest_getter):
        manifest_key = manifest_getter(period)

    if not archive_key:
        archive_key = str(getattr(meta, "archive_path", "") or "") or None

    size = getattr(meta, "file_size_bytes", None)
    try:
        size_bytes = int(size) if size is not None else None
    except (TypeError, ValueError):
        size_bytes = None
    if size_bytes is not None and size_bytes < 0:
        size_bytes = None

    return (
        str(archive_key) if archive_key else None,
        str(manifest_key) if manifest_key else None,
        size_bytes,
        "zip",
    )


def run_historical_acquisition(
    start_period: str,
    end_period: str,
    batch_size: int = 5000,
    force: bool = False,
    reference_period: str | None = None,
) -> int:
    """
    Execute historical SEC dataset acquisition from start_period to end_period
    using temporary disk files and bounded streaming batches to prevent high memory usage.

    The operational retention window is anchored to an explicit reference period.
    The requested backfill end period never defines that window.
    """
    from data.acquisition_state import (
        resolve_retention_reference_period,
        resolve_sec_index_authority_and_index,
        validate_acquisition_period_range,
        validate_retention_reference_input,
    )

    # Validate every acquisition input before any infrastructure, network,
    # archive or database access. A malformed year, a quarter outside Q1-Q4, or
    # a start later than the end stops the run here.
    period_range = validate_acquisition_period_range(start_period, end_period)

    # Validate the retention reference before the same boundaries are crossed.
    retention_request = validate_retention_reference_input(reference_period)

    # Resolve genuine SEC index discovery and explicit-quarter equality before
    # any database schema creation, migration, archive access or ingestion. A
    # discovery failure stops the run here, before any mutation. The SEC index is
    # fetched and parsed once; the same snapshot supplies the exact published
    # URL for every acquired quarter.
    discovered_period, sec_index = resolve_sec_index_authority_and_index(
        retention_request, end_period=end_period
    )

    import hashlib
    import os
    import tempfile
    import zipfile
    from archive import (
        ArchiveError,
        ArchiveMetadata,
        ArchiveNotFoundError,
        get_archive_backend,
        validate_zip_bytes_for_recovery,
        validate_zip_file_for_acquisition,
    )
    from config.environment import load_environment
    from data.acquisition_state import (
        AcquisitionStateManager,
        get_period_authority_report,
    )
    from data.sec_dataset_pipeline import (
        download_dataset_zip_to_file,
        normalize_bulk_record,
        parse_dataset_zip,
        validate_bulk_record,
            SECDatasetError,
        SECDatasetDownloadError,
    )
    from database.connection import connect
    from storage.repository import (
        count_records,
        is_postgresql_url,
        store_bulk_insider_transactions,
        store_provenance,
        get_dataset_period_provenance,
        get_dataset_period_provenance_checksum,
        ProvenanceChecksumMismatchError,
        ProvenanceChecksumMissingError,
    )

    settings = load_environment()
    db_url = settings.database_url
    user_agent = settings.sec_user_agent

    archive_kwargs = {}
    if settings.sec_archive_bucket:
        archive_kwargs["bucket"] = settings.sec_archive_bucket
    if settings.sec_archive_endpoint_url:
        archive_kwargs["endpoint_url"] = settings.sec_archive_endpoint_url
    archive_kwargs["region_name"] = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "auto"

    archive_backend = get_archive_backend(
        backend_type=settings.sec_archive_backend,
        archive_path=settings.sec_archive_path,
        **archive_kwargs,
    )

    # The database schema and migrations are initialized only after SEC index
    # authority has been verified.
    state_mgr = AcquisitionStateManager(db_url)

    retention_years = getattr(settings, "sec_operational_retention_years", 3)

    # Resolve the retention reference against authoritative storage. This fails
    # closed when the reference is missing, malformed, or older than the latest
    # authoritative SEC dataset period.
    retention_ref = resolve_retention_reference_period(
        retention_request,
        discovered_period=discovered_period,
        end_period=end_period,
        database_url=db_url,
        archive_backend=archive_backend,
    )
    authority = get_period_authority_report(db_url, archive_backend)
    print(
        "Period authority: SEC dataset index discovery = "
        f"{authority['latest_available_sec'] or 'none'}; "
        "latest completed ingestion = "
        f"{authority['latest_completed_ingestion'] or 'none'}; "
        "latest archived = "
        f"{authority['latest_archived'] or 'none'}; "
        "latest cross-verified local = "
        f"{authority['latest_cross_verified'] or 'none'}. "
        "Local ingestion and archive state are evidence only."
    )
    print(
        f"Operational retention reference period: {retention_ref} "
        f"(retention_years={retention_years})."
    )
    if retention_request == "auto":
        print(
            "Retention reference source: genuine SEC dataset index discovery "
            "(reference_period 'auto')."
        )
    else:
        print(
            "Retention reference source: genuine SEC dataset index discovery; "
            f"the operator quarter '{retention_request}' matched the discovered "
            f"latest SEC dataset period '{retention_ref}'."
        )


    periods_processed = 0
    periods_downloaded = 0
    total_parsed = 0
    total_inserted = 0
    total_duplicates = 0
    total_invalid = 0
    total_failures = 0
    total_archives_reacquired = 0

    print(f"Starting historical acquisition from {start_period} to {end_period} (batch_size={batch_size})...")

    for year, qtr, period_str in period_range:
        periods_processed += 1

        # Neon ingestion state is NOT proof that the immutable archive exists.
        # Keep the two states distinct: a period is skipped only when its R2
        # archive is verified (ZIP + manifest + matching checksum) as well.
        archive_reacquire_only = False
        if not force and state_mgr.should_skip_period(period_str):
            verified_meta = _verify_archive_integrity(archive_backend, period_str)
            if verified_meta is not None:
                # A complete, internally consistent archive is not enough to
                # authorize a skip. It must also match the original SEC ZIP
                # checksum recorded in Neon provenance. Fail closed before any
                # R2 or Neon mutation when that evidence is missing or differs.
                original_skip_checksum = (
                    get_dataset_period_provenance_checksum(db_url, period_str)
                )
                if not original_skip_checksum:
                    raise ProvenanceChecksumMissingError(
                        f"Period {period_str}: no usable original provenance "
                        "checksum found in Neon; manual reconciliation is required."
                    )
                verified_archive_checksum = str(
                    getattr(verified_meta, "sha256", "") or ""
                ).strip().lower()
                if (
                    not verified_archive_checksum
                    or verified_archive_checksum
                    != str(original_skip_checksum).strip().lower()
                ):
                    raise ProvenanceChecksumMismatchError(
                        f"Period {period_str}: provenance checksum mismatch: "
                        f"original Neon checksum {original_skip_checksum!r} does "
                        f"not match verified R2 archive checksum "
                        f"{verified_archive_checksum!r}. Skip stopped; the "
                        "existing R2 archive was not changed."
                    )
                print(
                    f"Period {period_str}: Neon ingestion COMPLETED, R2 archive "
                    "verified, and archive checksum matches original Neon "
                    "provenance. Skipping."
                )
                continue

            print(
                f"Period {period_str}: Neon ingestion COMPLETED but the R2 archive is missing "
                "or incomplete. Reacquiring the SEC source archive only; existing Neon "
                "transactions will not be reinserted."
            )
            archive_reacquire_only = True

        print(f"Processing period {period_str}...")

        # The temporary ZIP is created inside the guarded block so that every exit
        # path, including a missing or mismatching provenance checksum, removes it.
        temp_zip_path = None
        try:
            # Create temporary file for working ZIP archive
            temp_fd, temp_zip_path = tempfile.mkstemp(suffix=".zip", prefix=f"sec_{period_str}_")
            os.close(temp_fd)

            # For a completed period whose archive must be recovered, protect the
            # original Neon provenance checksum before any replacement archive is
            # processed. A missing checksum fails closed and requires manual
            # reconciliation; a checksum is compared with the newly downloaded SEC
            # ZIP before any R2 upload or provenance mutation.
            original_provenance_checksum = None
            if archive_reacquire_only:
                original_provenance_checksum = (
                    get_dataset_period_provenance_checksum(db_url, period_str)
                )
                if not original_provenance_checksum:
                    raise ProvenanceChecksumMissingError(
                        f"Period {period_str}: no usable original provenance "
                        "checksum found in Neon; manual reconciliation is required."
                    )

            # A verified immutable archive is reusable without requiring its period to
            # appear in the current SEC index. Resolve the exact published URL only
            # when an archive must actually be (re)acquired; a missing URL then
            # fails closed and never falls back to build_dataset_url().
            dataset_url = None

            # Step 1: Reuse existing intact archive or recover incomplete archive or download anew
            archive_reused = False
            if archive_backend.exists(period_str):
                archive_reused = True
                print(f"Period {period_str}: Found existing immutable archive. Reusing archive.")
                zip_bytes = archive_backend.get(period_str)
                with open(temp_zip_path, "wb") as f:
                    f.write(zip_bytes)
                saved_meta = archive_backend.metadata(period_str)
            else:
                # An archive must actually be (re)acquired here, so the exact
                # published SEC URL is required and fails closed when absent.
                if dataset_url is None:
                    dataset_url = sec_index.url_for(period_str)

                # Check for partial / incomplete archive recovery.
                #
                # Storage errors MUST propagate. They must never be interpreted as
                # "incomplete data" and must never trigger deletion or a fresh SEC
                # download.
                if archive_backend.is_incomplete(period_str):
                    print(
                        f"Period {period_str}: Found incomplete archive. "
                        f"Attempting reconciliation."
                    )

                    try:
                        zip_bytes = archive_backend.get_incomplete_zip(period_str)

                        with open(temp_zip_path, "wb") as f:
                            f.write(zip_bytes)

                        # A matching SHA-256 alone does not prove that the orphan
                        # ZIP is usable. Validate the structure and every entry CRC
                        # before a manifest can be created. Never delete the object
                        # and never start a replacement SEC download on failure.
                        validate_zip_bytes_for_recovery(zip_bytes, period_str)

                        hasher = hashlib.sha256()
                        file_size = os.path.getsize(temp_zip_path)

                        with open(temp_zip_path, "rb") as f:
                            while chunk := f.read(1024 * 1024):
                                hasher.update(chunk)

                        zip_checksum = hasher.hexdigest()

                        if (
                            archive_reacquire_only
                            and original_provenance_checksum is not None
                            and zip_checksum != original_provenance_checksum
                        ):
                            raise ProvenanceChecksumMismatchError(
                                f"Period {period_str}: provenance checksum mismatch: "
                                f"original Neon checksum {original_provenance_checksum!r} "
                                f"does not match recovered SEC ZIP checksum "
                                f"{zip_checksum!r}. Recovery stopped before R2 "
                                "upload."
                            )

                        archive_meta = ArchiveMetadata(
                            period=period_str,
                            source="SEC",
                            source_url=dataset_url,
                            sha256=zip_checksum,
                            validation_status="validated",
                            file_size_bytes=file_size,
                        )

                        saved_meta = archive_backend.put(
                            period=period_str,
                            content=temp_zip_path,
                            metadata=archive_meta,
                        )

                    except ArchiveNotFoundError:
                        # A manifest exists but its ZIP is missing. Reacquire the
                        # official SEC source; put() enforces immutability against
                        # the existing manifest (a differing SHA is rejected).
                        pass

                    except ArchiveError:
                        # Storage/auth/network failures are fatal.
                        # Never delete the orphan archive and never fall back to SEC.
                        raise

                    except (zipfile.BadZipFile, ValueError) as exc:
                        # An orphan ZIP that is not a usable archive is preserved for
                        # operator investigation. Never delete it automatically and
                        # never fall back to a SEC re-download that could hide it.
                        raise ArchiveError(
                            f"Incomplete archive for period {period_str} has an invalid "
                            f"or unreadable ZIP: {exc}. The orphan ZIP object is left "
                            "unchanged. Operator action is required before this period "
                            "can be recovered."
                        ) from exc

                # Download from SEC if temp ZIP is not available or not valid
                if not os.path.exists(temp_zip_path) or os.path.getsize(temp_zip_path) == 0 or not zipfile.is_zipfile(temp_zip_path):
                    download_dataset_zip_to_file(
                        year,
                        qtr,
                        user_agent=user_agent,
                        target_path=temp_zip_path,
                        url=dataset_url,
                    )
                    periods_downloaded += 1

                # ZIP Validation must happen before the first immutable archive
                # write. is_zipfile() only proves that a ZIP structure exists, so
                # the ZIP is opened, required to be non-empty, and every entry CRC
                # is tested here. A corrupt download never reaches R2, the archive
                # manifest, provenance or ingestion.
                validate_zip_file_for_acquisition(temp_zip_path, period_str)

                # SHA-256 calculation
                hasher = hashlib.sha256()
                file_size = os.path.getsize(temp_zip_path)
                with open(temp_zip_path, "rb") as f:
                    while chunk := f.read(1024 * 1024):
                        hasher.update(chunk)
                zip_checksum = hasher.hexdigest()

                if (
                    archive_reacquire_only
                    and original_provenance_checksum is not None
                    and zip_checksum != original_provenance_checksum
                ):
                    raise ProvenanceChecksumMismatchError(
                        f"Period {period_str}: provenance checksum mismatch: "
                        f"original Neon checksum {original_provenance_checksum!r} "
                        f"does not match newly downloaded SEC ZIP checksum "
                        f"{zip_checksum!r}. Recovery stopped before R2 upload."
                    )

                # Immutable Archive persistence
                archive_meta = ArchiveMetadata(
                    period=period_str,
                    source="SEC",
                    source_url=dataset_url,
                    sha256=zip_checksum,
                    validation_status="validated",
                    file_size_bytes=file_size,
                )
                saved_meta = archive_backend.put(
                    period=period_str,
                    content=temp_zip_path,
                    metadata=archive_meta,
                )

            # Durability gate: never treat a period as archived until the persisted
            # ZIP and manifest are verified together against the manifest checksum.
            verified_meta = _verify_archive_integrity(archive_backend, period_str)
            if verified_meta is None:
                raise ArchiveError(
                    f"Archive persistence verification failed for period {period_str}: "
                    "the archive ZIP or manifest is missing after upload."
                )
            saved_meta = verified_meta

            # Dataset Provenance tracking
            # Preserve the original provenance checksum for completed periods that
            # are only recovering their R2 archive. Re-running store_provenance
            # here would overwrite historical evidence.
            if not archive_reacquire_only:
                # Never rewrite an original SEC source URL or checksum just
                # because the SEC publishes a different URL today. The first
                # preserved provenance stays authoritative; only missing archive
                # pointers and metadata are added.
                existing_provenance = get_dataset_period_provenance(
                    db_url, period_str, source="SEC", record_type="dataset_period"
                )
                original_reference = dataset_url
                if not original_reference:
                    original_reference = str(
                        getattr(saved_meta, "source_url", "") or ""
                    )
                original_checksum = saved_meta.sha256
                if existing_provenance is not None and archive_reused:
                    original_reference = str(
                        existing_provenance.get("source_reference")
                        or original_reference
                        or ""
                    )
                    original_checksum = str(
                        existing_provenance.get("checksum") or saved_meta.sha256
                    )

                (
                    archive_object_key,
                    manifest_object_key,
                    file_size_bytes,
                    archive_format,
                ) = _archive_catalog_pointers(
                    archive_backend, period_str, saved_meta
                )

                store_provenance(
                    db_url,
                    record_type="dataset_period",
                    record_id=period_str,
                    source="SEC",
                    source_reference=original_reference,
                    checksum=original_checksum,
                    validation_status="validated",
                    archive_object_key=archive_object_key,
                    manifest_object_key=manifest_object_key,
                    file_size_bytes=file_size_bytes,
                    archive_format=archive_format,
                )

            if archive_reacquire_only:
                # Neon ingestion already completed for this period. The archive was
                # the only missing artifact, so leave ingestion state untouched.
                total_archives_reacquired += 1
                print(
                    f"Period {period_str}: R2 archive reacquired and verified. "
                    "Neon ingestion state left unchanged and no transactions reinserted."
                )
                continue

            within_retention = AcquisitionStateManager.is_within_operational_retention(
                period_str,
                reference_period=retention_ref,
                retention_years=retention_years,
            )

            # Normalized Ingestion
            p_parsed = 0
            p_invalid = 0
            p_inserted = 0
            p_duplicates = 0
            batch = []

            parse_source_url = dataset_url or str(
                getattr(saved_meta, "source_url", "") or ""
            )
            for raw_record in parse_dataset_zip(temp_zip_path, source_url=parse_source_url):
                p_parsed += 1
                norm_rec = normalize_bulk_record(raw_record)
                val_res = validate_bulk_record(norm_rec)

                if val_res.is_valid:
                    if within_retention:
                        batch.append(norm_rec)
                else:
                    p_invalid += 1

                if within_retention and len(batch) >= batch_size:
                    b_ins, b_dup = _flush_bulk_insider_batch(
                        db_url,
                        batch,
                        store_raw_payload=settings.sec_store_raw_payload,
                        source_period=period_str,
                    )
                    p_inserted += b_ins
                    p_duplicates += b_dup
                    batch.clear()

            # Process final remaining batch for period if within retention window
            if within_retention and batch:
                b_ins, b_dup = _flush_bulk_insider_batch(
                    db_url,
                    batch,
                    store_raw_payload=settings.sec_store_raw_payload,
                    source_period=period_str,
                )
                p_inserted += b_ins
                p_duplicates += b_dup
                batch.clear()

            if not within_retention:
                print(f"Period {period_str}: Outside operational retention window ({retention_years} years relative to {retention_ref}). Archived in R2, skipped Neon transaction insertion.")

            # Mark COMPLETED only after normalized ingestion completes successfully
            state_mgr.record_period_completion(
                period=period_str,
                records_parsed=p_parsed,
                records_inserted=p_inserted,
                duplicates_count=p_duplicates,
                invalid_count=p_invalid,
                failures_count=0,
                status="COMPLETED",
            )

            total_parsed += p_parsed
            total_inserted += p_inserted
            total_duplicates += p_duplicates
            total_invalid += p_invalid

            print(
                f"Period {period_str}: Parsed {p_parsed}, Inserted {p_inserted}, "
                f"Duplicates {p_duplicates}, Invalid {p_invalid}"
            )

        except (SECDatasetDownloadError, SECDatasetError, zipfile.BadZipFile, ValueError) as exc:
            if isinstance(
                exc, (ProvenanceChecksumMismatchError, ProvenanceChecksumMissingError)
            ):
                # Provenance failures are fatal for the run and must never be
                # downgraded to a recoverable FAILED period.
                raise
            total_failures += 1
            if archive_reacquire_only:
                # Never downgrade a completed Neon ingestion state because archive
                # reacquisition failed. The archive stays incomplete and retryable.
                print(
                    f"Period {period_str}: Archive reacquisition error ({exc}). "
                    "Neon ingestion state kept as COMPLETED; archive remains incomplete "
                    "and will be retried on the next run."
                )
            else:
                print(f"Period {period_str}: Recoverable dataset ingestion error ({exc}). Marking FAILED.")
                state_mgr.record_period_completion(
                    period=period_str,
                    records_parsed=0,
                    records_inserted=0,
                    duplicates_count=0,
                    invalid_count=0,
                    failures_count=1,
                    status="FAILED",
                )

        finally:
            # Always clean up temporary ZIP file from disk
            if temp_zip_path is not None and os.path.exists(temp_zip_path):
                try:
                    os.remove(temp_zip_path)
                except OSError:
                    pass

    # Calculate final database stats
    final_count = count_records(db_url, "insider_transactions")

    earliest_date = None
    latest_date = None

    tx_date_sql = (
        "SELECT MIN(transaction_date), MAX(transaction_date) FROM insider_transactions WHERE transaction_date IS NOT NULL"
        if is_postgresql_url(db_url) else
        "SELECT MIN(transaction_date), MAX(transaction_date) FROM insider_transactions WHERE transaction_date IS NOT NULL AND transaction_date != ''"
    )
    with connect(db_url) as conn:
        cursor = conn.execute(tx_date_sql)
        row = cursor.fetchone()
        if row:
            earliest_date, latest_date = row[0], row[1]

    print("\n================ HISTORICAL ACQUISITION SUMMARY ================")
    print(f"Periods processed: {periods_processed}")
    print(f"Periods downloaded: {periods_downloaded}")
    print(f"Missing archives reacquired: {total_archives_reacquired}")
    print(f"Records parsed: {total_parsed}")
    print(f"Records inserted: {total_inserted}")
    print(f"Duplicates: {total_duplicates}")
    print(f"Invalid records: {total_invalid}")
    print(f"Failures: {total_failures}")
    print(f"Final database count: {final_count}")
    print(f"Earliest transaction date: {earliest_date}")
    print(f"Latest transaction date: {latest_date}")
    print("================================================================")

    if total_failures > 0:
        print(f"Historical acquisition finished with {total_failures} period failure(s). Returning non-zero exit code.", file=sys.stderr)
        return 1

    return 0


def main() -> int:
    """
    Main executable entry point for Insider Trade Bot 2.0.

    Startup order:
        1. Load environment configuration.
        2. Validate configuration.
        3. Configure application logging.
        4. Assemble and start the application runtime.

    Live trading remains controlled by the application's execution
    and safety layers and is disabled by default.
    """

    if len(sys.argv) >= 2 and sys.argv[1] in ("storage_audit", "storage-audit"):
        from scripts.storage_audit import main as audit_main
        sys.argv.pop(1)
        return audit_main()

    if len(sys.argv) >= 2 and sys.argv[1] in ("storage_maintenance", "storage-maintenance"):
        from scripts.storage_maintenance import main as maint_main
        sys.argv.pop(1)
        return maint_main()

    if len(sys.argv) >= 2 and sys.argv[1] in (
        "normalized_export",
        "normalized-export",
        "normalized_archive_export",
        "normalized-archive-export",
    ):
        from archive.normalized_export import main as normalized_export_main

        sys.argv.pop(1)
        return normalized_export_main()

    if len(sys.argv) >= 2 and sys.argv[1] in ("historical", "historical_acquisition"):
        # Argument parsing for historical acquisition
        import argparse
        parser = argparse.ArgumentParser(prog="historical acquisition")
        parser.add_argument("cmd", nargs="*")
        parser.add_argument("--start", default="2006-Q1", help="Start period (e.g. 2006-Q1)")
        parser.add_argument("--end", default="2026-Q2", help="End period (e.g. 2026-Q2)")
        parser.add_argument("--batch-size", type=int, default=5000, help="Batch size for database insertion")
        parser.add_argument("--force", action="store_true", help="Force re-processing of completed periods")
        parser.add_argument(
            "--reference-period",
            default=None,
            help=(
                "Authoritative SEC dataset period used as the operational "
                "retention reference (required for historical acquisition). "
                "Example: 2026-Q2"
            ),
        )
        args = parser.parse_args()
        try:
            return run_historical_acquisition(
                args.start,
                args.end,
                batch_size=args.batch_size,
                force=args.force,
                reference_period=args.reference_period,
            )
        except ValueError as exc:
            print(f"Historical acquisition configuration error: {exc}", file=sys.stderr)
            return 2

    try:
        settings = load_environment()

        EnvironmentValidator().require_valid(settings)

        configure_logging(
            level=settings.log_level,
            logs_directory=settings.log_directory,
        )

        configuration = ApplicationConfiguration(
            environment=settings.environment,
            paper_trading_enabled=settings.paper_trading,
            live_trading_enabled=settings.live_trading,
            telegram_enabled=settings.telegram_enabled,
            historical_data_available=False,
            strict_mode=settings.strict_mode,
        )

        agent = AgentBootstrap(
            configuration=configuration,
        ).build()

        result = agent.entrypoint.start()

    except (
        EnvironmentConfigurationError,
        EnvironmentValidationError,
        ValueError,
    ) as exc:
        print(
            f"Startup configuration error: {exc}",
            file=sys.stderr,
        )
        return 1

    except Exception as exc:
        print(
            f"Agent startup error: {exc}",
            file=sys.stderr,
        )
        return 1

    if not result.success:
        print(
            f"Agent startup failed: {result.message}",
            file=sys.stderr,
        )
        return 1

    print("Insider Trade Bot 2.0 started successfully.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


# Normalized archive export runner aliases for compatibility.
def run_normalized_archive_export(*args, **kwargs):
    from archive.normalized_export import run_normalized_archive_export as _run

    return _run(*args, **kwargs)


run_normalized_parquet_export = run_normalized_archive_export
run_historical_normalized_export = run_normalized_archive_export
export_normalized_archives = run_normalized_archive_export
export_historical_normalized_archives = run_normalized_archive_export
build_normalized_archive_export_report = run_normalized_archive_export
build_normalized_export_report = run_normalized_archive_export
