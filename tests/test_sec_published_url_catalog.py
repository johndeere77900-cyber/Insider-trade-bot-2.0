"""Regression tests for SEC published-URL authority and R2 archive catalog metadata.

These tests use mocked SEC responses only. They never depend on live SEC
availability, a live database or live R2 storage.
"""

from __future__ import annotations

import sqlite3
import zipfile
from pathlib import Path

import pytest

from archive.s3 import S3SECArchive
from data import acquisition_state as acq
from data.acquisition_state import (
    SecDatasetIndex,
    _default_verify_sec_coverage_reference,
    _parse_sec_dataset_index,
    discover_sec_dataset_index,
    resolve_published_sec_dataset_url,
)
from data.sec_dataset_pipeline import (
    SECDatasetDownloadError,
    build_dataset_url,
    download_dataset_zip,
    download_dataset_zip_to_file,
)
from database.connection import _postgres_schema, initialize_database
from storage.repository import get_dataset_period_provenance, store_provenance

CURRENT_SEC_PATH = (
    "https://www.sec.gov/files/datastandardsinnovation/data/insider-transactions-data-sets"
)
LEGACY_SEC_PATH = (
    "https://www.sec.gov/files/structureddata/data/insider-transactions-data-sets"
)
CATALOG_COLUMNS = {
    "archive_object_key",
    "manifest_object_key",
    "file_size_bytes",
    "archive_format",
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _index_html(pairs: list[tuple[str, str]]) -> str:
    anchors = "".join(
        f'<a href="{url}">{period}</a>' for period, url in pairs
    )
    return f"<html><body>{anchors}</body></html>"


def _published(period: str, *, base: str = CURRENT_SEC_PATH) -> str:
    year, quarter = period[:4], period[-1]
    return f"{base}/{year}q{quarter}_form345.zip"


def _patch_index(monkeypatch, pairs: list[tuple[str, str]], reachable: bool = True):
    monkeypatch.setattr(
        acq, "_fetch_sec_dataset_index", lambda *a, **k: _index_html(pairs)
    )
    monkeypatch.setattr(acq, "_verify_sec_url_available", lambda *a, **k: reachable)


def _acquisition_env(monkeypatch, tmp_path: Path, name: str):
    db_url = f"sqlite:///{tmp_path / f'{name}.db'}"
    archive_dir = tmp_path / f"{name}_archive"
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("SEC_USER_AGENT", "TestBot/1.0 test@example.com")
    monkeypatch.setenv("SEC_ARCHIVE_BACKEND", "filesystem")
    monkeypatch.setenv("SEC_ARCHIVE_PATH", str(archive_dir))
    for key in (
        "SEC_LATEST_AVAILABLE_PERIOD",
        "SEC_COVERAGE_REFERENCE_PERIOD",
        "SEC_COVERAGE_REFERENCE",
        "SEC_LATEST_SEC_PERIOD",
        "PRODUCTION_DATABASE_URL",
        "PRODUCTION_R2_BUCKET",
        "LEAN_TEST_DATABASE_URL",
        "LEAN_TEST_R2_BUCKET",
    ):
        monkeypatch.delenv(key, raising=False)
    return db_url, archive_dir


class _FakeResponse:
    status = 200

    def __init__(self, data: bytes) -> None:
        self._data = data
        self._pos = 0

    def read(self, size: int = -1) -> bytes:
        if size is None or size < 0:
            chunk = self._data[self._pos:]
            self._pos = len(self._data)
            return chunk
        chunk = self._data[self._pos:self._pos + size]
        self._pos += len(chunk)
        return chunk

    def __enter__(self) -> "_FakeResponse":
        return self

    def __exit__(self, *exc_info) -> bool:
        return False


def _zip_bytes() -> bytes:
    import io

    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n0000000001-06-000001\n")
    return buffer.getvalue()


def _table_columns(db_file: Path, table: str) -> set[str]:
    with sqlite3.connect(str(db_file)) as conn:
        return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}


# ---------------------------------------------------------------------------
# SEC index parsing and exact published URLs
# ---------------------------------------------------------------------------


def test_index_links_under_current_published_path_are_parsed() -> None:
    """Links on the current SEC published path map to their exact URLs."""
    q2 = _published("2026-Q2")
    q3 = _published("2026-Q3")
    mapping = _parse_sec_dataset_index(_index_html([("2026-Q2", q2), ("2026-Q3", q3)]))

    assert mapping == {"2026-Q2": q2, "2026-Q3": q3}
    assert mapping["2026-Q2"] == (
        "https://www.sec.gov/files/datastandardsinnovation/data/"
        "insider-transactions-data-sets/2026q2_form345.zip"
    )
    assert "datastandardsinnovation" in mapping["2026-Q2"]
    assert "structureddata" not in mapping["2026-Q2"]


def test_2026_q2_and_q3_use_exact_published_urls(monkeypatch) -> None:
    q2 = _published("2026-Q2")
    q3 = _published("2026-Q3")
    _patch_index(monkeypatch, [("2026-Q2", q2), ("2026-Q3", q3)])

    index = discover_sec_dataset_index()

    assert index.latest_period == "2026-Q3"
    assert index.url_for("2026-Q2") == q2
    assert index.url_for("2026-Q3") == q3


def test_availability_verification_uses_exact_published_url(monkeypatch) -> None:
    published = _published("2026-Q2")
    seen: list[str] = []
    _patch_index(monkeypatch, [("2026-Q2", published)])
    monkeypatch.setattr(
        acq, "_verify_sec_url_available", lambda url, *a, **k: seen.append(url) or True
    )

    assert _default_verify_sec_coverage_reference("2026-Q2") is True
    assert seen == [published]


def test_availability_verification_fails_closed_without_published_url(monkeypatch) -> None:
    _patch_index(monkeypatch, [("2026-Q3", _published("2026-Q3"))])

    assert _default_verify_sec_coverage_reference("2026-Q2") is False


def test_current_published_path_differs_from_legacy_path() -> None:
    """The current published path is not the obsolete legacy path."""
    assert CURRENT_SEC_PATH != LEGACY_SEC_PATH
    assert "datastandardsinnovation" in CURRENT_SEC_PATH
    assert "structureddata" in LEGACY_SEC_PATH


def test_missing_period_url_fails_closed() -> None:
    with pytest.raises(RuntimeError, match="No published SEC dataset URL"):
        resolve_published_sec_dataset_url(
            "2026-Q4", published_urls={"2026-Q3": _published("2026-Q3")}
        )


def test_conflicting_period_urls_fail_closed() -> None:
    html = _index_html(
        [
            ("2026-Q2", _published("2026-Q2")),
            ("2026-Q2", _published("2026-Q2", base="https://www.sec.gov/other")),
        ]
    )
    with pytest.raises(ValueError, match="Inconsistent published URLs"):
        _parse_sec_dataset_index(html)


# ---------------------------------------------------------------------------
# Published SEC URL validation (security)
# ---------------------------------------------------------------------------


def test_parser_accepts_official_absolute_url() -> None:
    published = _published("2026-Q3")
    mapping = _parse_sec_dataset_index(_index_html([("2026-Q3", published)]))

    assert mapping["2026-Q3"] == published


def test_parser_accepts_genuine_sec_subdomain() -> None:
    published = "https://data.sec.gov/files/2026q3_form345.zip"
    mapping = _parse_sec_dataset_index(_index_html([("2026-Q3", published)]))

    assert mapping["2026-Q3"] == published


def test_parser_resolves_relative_link_against_official_host() -> None:
    mapping = _parse_sec_dataset_index(
        _index_html([("2026-Q3", "/files/2026q3_form345.zip")])
    )

    assert mapping["2026-Q3"] == "https://www.sec.gov/files/2026q3_form345.zip"


def test_parser_resolves_path_relative_link_against_official_host() -> None:
    """A path-relative link resolves against the official index base URL."""
    mapping = _parse_sec_dataset_index(
        _index_html([("2026-Q3", "files/2026q3_form345.zip")])
    )

    assert mapping["2026-Q3"] == "https://www.sec.gov/files/2026q3_form345.zip"


def test_parser_rejects_protocol_relative_external_link() -> None:
    """A protocol-relative link to another host is not trusted."""
    with pytest.raises(ValueError):
        _parse_sec_dataset_index(
            _index_html([("2026-Q3", "//evil.example/files/2026q3_form345.zip")])
        )
    with pytest.raises(ValueError):
        _parse_sec_dataset_index(
            _index_html([("2026-Q3", "//www.sec.gov.attacker.test/2026q3_form345.zip")])
        )


def test_parser_accepts_protocol_relative_official_link() -> None:
    mapping = _parse_sec_dataset_index(
        _index_html([("2026-Q3", "//www.sec.gov/files/2026q3_form345.zip")])
    )

    assert mapping["2026-Q3"] == "https://www.sec.gov/files/2026q3_form345.zip"


@pytest.mark.parametrize(
    "published",
    [
        " https://www.sec.gov/files/2026q3_form345.zip",
        "https://www.sec.gov/files/2026q3_form345.zip ",
        "\thttps://www.sec.gov/files/2026q3_form345.zip",
        "https://www.sec.gov/files/2026q3_form345.zip\n",
    ],
)
def test_parser_does_not_strip_whitespace_before_validation(published: str) -> None:
    """A padded link is rejected, not silently trimmed into a valid URL."""
    with pytest.raises(ValueError):
        _parse_sec_dataset_index(_index_html([("2026-Q3", published)]))


@pytest.mark.parametrize(
    "published",
    [
        "https://evil.example/files/2026q3_form345.zip",
        "https://sec.gov.example.com/files/2026q3_form345.zip",
        "https://www.sec.gov.attacker.test/files/2026q3_form345.zip",
        "http://www.sec.gov/files/2026q3_form345.zip",
        "https://user:secret@www.sec.gov/files/2026q3_form345.zip",
        "https://www.sec.gov:8443/files/2026q3_form345.zip",
        "https://www.sec.gov:bad/files/2026q3_form345.zip",
        "https:///files/2026q3_form345.zip",
        "https://www.sec.gov:/files/2026q3_form345.zip",
        "https://[::1/files/2026q3_form345.zip",
    ],
)
def test_parser_rejects_invalid_published_url(published: str) -> None:
    """External, lookalike, insecure, credential, port and malformed URLs fail."""
    with pytest.raises(ValueError):
        _parse_sec_dataset_index(_index_html([("2026-Q3", published)]))


def test_parser_accepts_explicit_port_443() -> None:
    published = "https://www.sec.gov:443/files/2026q3_form345.zip"
    mapping = _parse_sec_dataset_index(_index_html([("2026-Q3", published)]))

    assert mapping["2026-Q3"] == published


def test_parser_never_rebuilds_a_rejected_url() -> None:
    """A rejected link fails the whole parse instead of being replaced."""
    html = _index_html(
        [
            ("2026-Q2", _published("2026-Q2")),
            ("2026-Q3", "https://evil.example/files/2026q3_form345.zip"),
        ]
    )
    with pytest.raises(ValueError):
        _parse_sec_dataset_index(html)


def test_parsed_mapping_cannot_be_mutated() -> None:
    mapping = _parse_sec_dataset_index(
        _index_html([("2026-Q3", _published("2026-Q3"))])
    )

    with pytest.raises(TypeError):
        mapping["2026-Q4"] = _published("2026-Q4")  # type: ignore[index]
    with pytest.raises(TypeError):
        del mapping["2026-Q3"]  # type: ignore[attr-defined]
    with pytest.raises(AttributeError):
        mapping.clear()  # type: ignore[attr-defined]


def test_resolver_rejects_injected_invalid_mapping() -> None:
    """Callers cannot bypass parser validation by supplying their own mapping."""
    with pytest.raises(ValueError):
        resolve_published_sec_dataset_url(
            "2026-Q3",
            published_urls={"2026-Q3": "https://evil.example/2026q3_form345.zip"},
        )
    with pytest.raises(ValueError):
        resolve_published_sec_dataset_url(
            "2026-Q3",
            published_urls={"2026-Q3": "http://www.sec.gov/2026q3_form345.zip"},
        )


def test_snapshot_copies_and_freezes_source_mapping() -> None:
    published = _published("2026-Q3")
    source = {"2026-Q3": published}
    index = SecDatasetIndex(published_urls=source, latest_period="2026-Q3")

    source["2026-Q3"] = "https://evil.example/2026q3_form345.zip"
    source["2026-Q4"] = _published("2026-Q4")

    assert index.published_urls == {"2026-Q3": published}
    assert index.url_for("2026-Q3") == published


def test_snapshot_mapping_rejects_every_mutation() -> None:
    index = SecDatasetIndex(
        published_urls={"2026-Q3": _published("2026-Q3")}, latest_period="2026-Q3"
    )

    with pytest.raises(TypeError):
        index.published_urls["2026-Q4"] = _published("2026-Q4")  # type: ignore[index]
    with pytest.raises(TypeError):
        del index.published_urls["2026-Q3"]  # type: ignore[attr-defined]
    with pytest.raises(AttributeError):
        index.published_urls.clear()  # type: ignore[attr-defined]
    with pytest.raises(AttributeError):
        index.published_urls.update(  # type: ignore[attr-defined]
            {"2026-Q4": _published("2026-Q4")}
        )
    with pytest.raises(AttributeError):
        index.published_urls.pop("2026-Q3")  # type: ignore[attr-defined]
    with pytest.raises(AttributeError):
        index.published_urls.setdefault(  # type: ignore[attr-defined]
            "2026-Q4", _published("2026-Q4")
        )
    with pytest.raises(
        (AttributeError, TypeError)
    ):
        SecDatasetIndex(  # frozen dataclass
            published_urls={}, latest_period="2026-Q3"
        ).published_urls = {}


def test_snapshot_rejects_non_mapping_urls() -> None:
    with pytest.raises(ValueError):
        SecDatasetIndex(  # type: ignore[arg-type]
            published_urls=[("2026-Q3", _published("2026-Q3"))],
            latest_period="2026-Q3",
        )


# ---------------------------------------------------------------------------
# Download functions honor the supplied URL
# ---------------------------------------------------------------------------


def test_download_to_file_uses_supplied_url(monkeypatch, tmp_path: Path) -> None:
    published = _published("2026-Q2", base="https://www.sec.gov/published-copy")
    requested: list[str] = []

    def fake_urlopen(req, timeout=60):
        requested.append(req.full_url)
        return _FakeResponse(_zip_bytes())

    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)
    target = tmp_path / "2026-Q2.zip"

    result = download_dataset_zip_to_file(
        2026, 2, "TestBot/1.0", str(target), url=published
    )

    assert result == str(target)
    assert requested == [published]


def test_download_to_memory_uses_supplied_url(monkeypatch) -> None:
    published = _published("2026-Q3", base="https://www.sec.gov/published-copy")
    requested: list[str] = []

    def fake_urlopen(req, timeout=60):
        requested.append(req.full_url)
        return _FakeResponse(b"payload")

    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)

    assert download_dataset_zip(2026, 3, "TestBot/1.0", url=published) == b"payload"
    assert requested == [published]


def test_downloads_fail_closed_without_url(monkeypatch) -> None:
    def fail_urlopen(*args, **kwargs):
        raise AssertionError("no network request may run without a published URL")

    monkeypatch.setattr("urllib.request.urlopen", fail_urlopen)

    with pytest.raises(SECDatasetDownloadError, match="No published SEC dataset URL"):
        download_dataset_zip_to_file(2026, 2, "TestBot/1.0", "/tmp/never-used.zip")
    with pytest.raises(SECDatasetDownloadError, match="No published SEC dataset URL"):
        download_dataset_zip(2026, 2, "TestBot/1.0")


# ---------------------------------------------------------------------------
# Production acquisition uses the published URL and never the legacy pattern
# ---------------------------------------------------------------------------


def test_production_acquisition_uses_published_url(monkeypatch, tmp_path: Path) -> None:
    import main

    published = "https://www.sec.gov/published-copy/2006q1_form345.zip"
    _acquisition_env(monkeypatch, tmp_path, "published_url")
    _patch_index(monkeypatch, [("2006-Q1", published)])

    seen: list[str] = []

    def mock_download(year, qtr, user_agent, target_path, *, url=None):
        seen.append(url)
        with zipfile.ZipFile(target_path, "w") as zf:
            zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n1\n")
        return target_path

    monkeypatch.setattr(
        "data.sec_dataset_pipeline.download_dataset_zip_to_file", mock_download
    )
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])

    assert (
        main.run_historical_acquisition(
            "2006-Q1", "2006-Q1", reference_period="2006-Q1", force=True
        )
        == 0
    )
    assert seen == [published]
    assert seen[0] != build_dataset_url(2006, 1)


def test_production_acquisition_fails_closed_when_period_url_missing(
    monkeypatch, tmp_path: Path
) -> None:
    import main

    _acquisition_env(monkeypatch, tmp_path, "missing_url")
    _patch_index(monkeypatch, [("2006-Q2", _published("2006-Q2"))])

    downloads: list[int] = []
    monkeypatch.setattr(
        "data.sec_dataset_pipeline.download_dataset_zip_to_file",
        lambda *a, **k: downloads.append(1),
    )

    with pytest.raises(RuntimeError, match="No published SEC dataset URL"):
        main.run_historical_acquisition(
            "2006-Q1", "2006-Q1", reference_period="2006-Q2", force=True
        )
    assert downloads == []


def test_verified_archive_reusable_when_period_absent_from_index(
    monkeypatch, tmp_path: Path
) -> None:
    import main

    db_url, _ = _acquisition_env(monkeypatch, tmp_path, "reuse_absent")
    first_url = "https://www.sec.gov/published-copy/2006q1_form345.zip"

    downloads: list[str] = []

    def mock_download(year, qtr, user_agent, target_path, *, url=None):
        downloads.append(url)
        with zipfile.ZipFile(target_path, "w") as zf:
            zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n1\n")
        return target_path

    monkeypatch.setattr(
        "data.sec_dataset_pipeline.download_dataset_zip_to_file", mock_download
    )
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])

    # First run: period is published and gets archived.
    _patch_index(monkeypatch, [("2006-Q1", first_url), ("2006-Q2", _published("2006-Q2"))])
    assert (
        main.run_historical_acquisition(
            "2006-Q1", "2006-Q1", reference_period="2006-Q2", force=True
        )
        == 0
    )
    original = get_dataset_period_provenance(db_url, "2006-Q1")
    assert original is not None
    assert original["source_reference"] == first_url
    assert len(downloads) == 1

    # Second run: period is absent from the current SEC URL mapping, but the
    # verified archive still exists and must be reused without a download.
    _patch_index(monkeypatch, [("2006-Q2", _published("2006-Q2"))])
    assert (
        main.run_historical_acquisition(
            "2006-Q1", "2006-Q1", reference_period="2006-Q2", force=True
        )
        == 0
    )
    assert len(downloads) == 1

    reused = get_dataset_period_provenance(db_url, "2006-Q1")
    assert reused is not None
    assert reused["source_reference"] == first_url
    assert reused["archive_object_key"] is not None


def test_invalid_archive_is_not_silently_reused(
    monkeypatch, tmp_path: Path
) -> None:
    import main
    from archive import ArchiveError

    db_url, archive_dir = _acquisition_env(monkeypatch, tmp_path, "invalid_reuse")
    url = "https://www.sec.gov/published-copy/2006q1_form345.zip"

    def mock_download(year, qtr, user_agent, target_path, *, url=None):
        with zipfile.ZipFile(target_path, "w") as zf:
            zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n1\n")
        return target_path

    monkeypatch.setattr(
        "data.sec_dataset_pipeline.download_dataset_zip_to_file", mock_download
    )
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])
    _patch_index(monkeypatch, [("2006-Q1", url), ("2006-Q2", _published("2006-Q2"))])

    assert (
        main.run_historical_acquisition(
            "2006-Q1", "2006-Q1", reference_period="2006-Q2", force=True
        )
        == 0
    )

    # Corrupt the immutable archive bytes in place.
    zip_path = archive_dir / "2006-Q1.zip"
    with open(zip_path, "wb") as f:
        f.write(b"not a zip")

    with pytest.raises(ArchiveError):
        main.run_historical_acquisition(
            "2006-Q1", "2006-Q1", reference_period="2006-Q2", force=True
        )


def test_existing_archive_reuse_preserves_original_provenance(
    monkeypatch, tmp_path: Path
) -> None:
    import main

    db_url, _ = _acquisition_env(monkeypatch, tmp_path, "reuse")
    first_url = "https://www.sec.gov/published-copy/2006q1_form345.zip"
    later_url = "https://www.sec.gov/relocated/2006q1_form345.zip"

    downloads: list[str] = []

    def mock_download(year, qtr, user_agent, target_path, *, url=None):
        downloads.append(url)
        with zipfile.ZipFile(target_path, "w") as zf:
            zf.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n1\n")
        return target_path

    monkeypatch.setattr(
        "data.sec_dataset_pipeline.download_dataset_zip_to_file", mock_download
    )
    monkeypatch.setattr("data.sec_dataset_pipeline.parse_dataset_zip", lambda *a, **k: [])

    _patch_index(monkeypatch, [("2006-Q1", first_url)])
    assert (
        main.run_historical_acquisition(
            "2006-Q1", "2006-Q1", reference_period="2006-Q1", force=True
        )
        == 0
    )
    original = get_dataset_period_provenance(db_url, "2006-Q1")
    assert original is not None
    assert original["source_reference"] == first_url
    original_checksum = original["checksum"]
    assert original_checksum
    assert len(downloads) == 1

    _patch_index(monkeypatch, [("2006-Q1", later_url)])
    assert (
        main.run_historical_acquisition(
            "2006-Q1", "2006-Q1", reference_period="2006-Q1", force=True
        )
        == 0
    )

    reused = get_dataset_period_provenance(db_url, "2006-Q1")
    assert reused is not None
    assert reused["source_reference"] == first_url
    assert reused["checksum"] == original_checksum
    assert len(downloads) == 1
    assert reused["archive_object_key"] == "2006-Q1.zip"
    assert reused["manifest_object_key"] == "2006-Q1.json"
    assert reused["archive_format"] == "zip"
    assert reused["file_size_bytes"] == original["file_size_bytes"]


# ---------------------------------------------------------------------------
# Neon provenance catalog schema and metadata
# ---------------------------------------------------------------------------


def test_fresh_sqlite_schema_includes_catalog_fields(tmp_path: Path) -> None:
    db_file = tmp_path / "fresh.db"
    initialize_database(f"sqlite:///{db_file}")

    assert CATALOG_COLUMNS <= _table_columns(db_file, "provenance")


def test_fresh_postgres_schema_includes_catalog_fields() -> None:
    schema = _postgres_schema()

    for column in CATALOG_COLUMNS:
        assert column in schema


def test_existing_sqlite_schema_receives_additive_migration(tmp_path: Path) -> None:
    db_file = tmp_path / "legacy.db"
    with sqlite3.connect(str(db_file)) as conn:
        conn.execute(
            """
            CREATE TABLE provenance (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                record_type TEXT NOT NULL,
                record_id TEXT NOT NULL,
                source TEXT NOT NULL,
                source_reference TEXT,
                retrieved_at TEXT NOT NULL,
                checksum TEXT,
                validation_status TEXT NOT NULL,
                UNIQUE (record_type, record_id, source)
            )
            """
        )
        conn.execute(
            """
            INSERT INTO provenance (
                record_type, record_id, source, source_reference,
                retrieved_at, checksum, validation_status
            ) VALUES (
                'dataset_period', '2006-Q1', 'SEC', 'legacy-url',
                '2026-01-01T00:00:00+00:00', 'abc', 'validated'
            )
            """
        )
        conn.commit()

    initialize_database(f"sqlite:///{db_file}")

    assert CATALOG_COLUMNS <= _table_columns(db_file, "provenance")
    migrated = get_dataset_period_provenance(f"sqlite:///{db_file}", "2006-Q1")
    assert migrated is not None
    assert migrated["source_reference"] == "legacy-url"
    assert migrated["checksum"] == "abc"
    assert migrated["archive_object_key"] is None
    assert migrated["file_size_bytes"] is None


def test_provenance_store_and_retrieval_preserve_archive_metadata(tmp_path: Path) -> None:
    db_url = f"sqlite:///{tmp_path / 'catalog.db'}"
    initialize_database(db_url)

    store_provenance(
        db_url,
        record_type="dataset_period",
        record_id="2026-Q1",
        source="SEC",
        source_reference=CURRENT_SEC_PATH + "/2026q1_form345.zip",
        checksum="a" * 64,
        validation_status="validated",
        archive_object_key="sec-archives/2026-Q1.zip",
        manifest_object_key="sec-archives/2026-Q1.json",
        file_size_bytes=12345,
        archive_format="zip",
    )

    record = get_dataset_period_provenance(db_url, "2026-Q1")
    assert record is not None
    assert record["archive_object_key"] == "sec-archives/2026-Q1.zip"
    assert record["manifest_object_key"] == "sec-archives/2026-Q1.json"
    assert record["file_size_bytes"] == 12345
    assert record["archive_format"] == "zip"
    assert record["source_reference"] == CURRENT_SEC_PATH + "/2026q1_form345.zip"
    assert record["checksum"] == "a" * 64

    # A later call without archive fields must not clear stored pointers.
    store_provenance(
        db_url,
        record_type="dataset_period",
        record_id="2026-Q1",
        source="SEC",
        source_reference=record["source_reference"],
        checksum=record["checksum"],
        validation_status="validated",
    )
    again = get_dataset_period_provenance(db_url, "2026-Q1")
    assert again is not None
    assert again["archive_object_key"] == "sec-archives/2026-Q1.zip"
    assert again["manifest_object_key"] == "sec-archives/2026-Q1.json"
    assert again["file_size_bytes"] == 12345
    assert again["archive_format"] == "zip"


def test_r2_object_key_conventions(monkeypatch) -> None:
    monkeypatch.delenv("SEC_ARCHIVE_PREFIX", raising=False)
    backend = S3SECArchive(bucket="test-bucket", s3_client=object())

    assert backend.zip_object_key("2026-Q1") == "sec-archives/2026-Q1.zip"
    assert backend.manifest_object_key("2026-Q1") == "sec-archives/2026-Q1.json"
