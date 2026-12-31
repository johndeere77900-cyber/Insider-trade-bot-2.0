"""Offline tests for the read-only SEC date diagnostics helper."""

from __future__ import annotations

import hashlib
import io
import json
import sys
import zipfile
from pathlib import Path

import pytest

from archive import ArchiveMetadata
from archive.interface import validate_manifest_for_recovery, validate_zip_bytes_for_recovery
from scripts.verify_r2_readonly import ReadOnlyArchive
from scripts.diagnose_sec_date_validation import (
    DATE_STRING_LIMIT,
    DIAGNOSTIC_PERIODS,
    EXPECTED_ISSUE_COUNTS,
    R2_TARGET,
    _bounded_date,
    _date_format_matched,
    _is_affected,
    _parse_periods,
    analyze_period,
    build_diagnostic_record,
    get_commit_sha,
    parse_sec_date,
    read_period_zip,
    reconcile_counts,
    run_diagnostics,
    verify_period_archive,
)

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


def _tsv(header, rows):
    lines = ["\t".join(header)]
    for row in rows:
        lines.append("\t".join(row))
    return "\n".join(lines) + "\n"


def _make_zip(submission_rows, owner_rows, transaction_rows, period_report=True):
    header_sub = [
        "ACCESSION_NUMBER",
        "ISSUERCIK",
        "ISSUERNAME",
        "ISSUERTRADINGSYMBOL",
        "FILING_DATE",
        "DATE_OF_ORIG_SUB",
        "DOCUMENT_TYPE",
        "PERIOD_OF_REPORT",
    ]
    header_owner = ["ACCESSION_NUMBER", "RPTOWNERCIK", "RPTOWNERNAME"]
    header_trans = [
        "ACCESSION_NUMBER",
        "NONDERIV_TRANS_SK",
        "TRANS_FORM_TYPE",
        "TRANS_CODE",
        "SECURITY_TITLE",
        "TRANS_SHARES",
        "TRANS_PRICEPERSHARE",
        "TRANS_ACQUIRED_DISP_CD",
        "DIRECT_INDIRECT_OWNERSHIP",
        "TRANS_DATE",
    ]
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("SUBMISSION.tsv", _tsv(header_sub, submission_rows))
        archive.writestr("REPORTINGOWNER.tsv", _tsv(header_owner, owner_rows))
        archive.writestr("NONDERIV_TRANS.tsv", _tsv(header_trans, transaction_rows))
    return buffer.getvalue()


def _meta(period, zip_bytes):
    return ArchiveMetadata(
        period=period,
        source="SEC",
        sha256=hashlib.sha256(zip_bytes).hexdigest(),
        retrieved_at="2024-01-01T00:00:00+00:00",
        archive_path=f"sec-archives/{period}.zip",
        validation_status="validated",
        file_size_bytes=len(zip_bytes),
    )


class FakeBackend:
    def __init__(self, zip_bytes, meta, fail_get=False, bad_meta=False):
        self._zip = zip_bytes
        self._meta = meta
        self._fail_get = fail_get
        self._bad_meta = bad_meta

    def metadata(self, period):
        if self._bad_meta:
            raise ValueError("bad manifest")
        return self._meta

    def get(self, period):
        if self._fail_get:
            raise FileNotFoundError("missing")
        return self._zip

    def zip_object_key(self, period):
        return f"sec-archives/{period}.zip"

    def manifest_object_key(self, period):
        return f"sec-archives/{period}.json"

    def exists(self, period):
        return True

    def checksum(self, period):
        return self._meta.sha256

    def list(self):
        return []


def test_self_check():
    from scripts.diagnose_sec_date_validation import self_check

    assert self_check() == 0


def test_wrapper_blocks_writes():
    backend = FakeBackend(b"x", _meta("2024-Q1", b"x"))
    guard = ReadOnlyArchive(backend)
    for op in ("put", "delete_incomplete_archive", "delete_object", "_get_client"):
        with pytest.raises(Exception):
            getattr(guard, op)


def test_parse_periods():
    assert _parse_periods("2024-Q1, 2024-Q2") == ["2024-Q1", "2024-Q2"]
    with pytest.raises(ValueError):
        _parse_periods("bad")


def test_successful_archive_retrieval_and_verification():
    period = "2024-Q1"
    zb = _make_zip(
        [["A1", "0000000001", "Issuer", "TST", "2024-01-02", "", "4", "2023-12-31"]],
        [["A1", "0000000002", "Owner"]],
        [["A1", "1", "4", "P", "Common", "10", "5", "A", "D", "2024-01-01"]],
    )
    meta = _meta(period, zb)
    guard = ReadOnlyArchive(FakeBackend(zb, meta))
    entry = verify_period_archive(guard, period)
    assert entry["result"] == "verified"
    res = analyze_period(guard, period)
    assert res["archive_verified"] is True


def test_missing_archive_failure():
    period = "2024-Q1"
    zb = _make_zip([], [], [])
    meta = _meta(period, zb)
    guard = ReadOnlyArchive(FakeBackend(zb, meta, fail_get=True))
    entry = verify_period_archive(guard, period)
    assert entry["result"] == "failed"
    with pytest.raises(Exception):
        read_period_zip(guard, period)


def test_invalid_manifest_failure():
    period = "2024-Q1"
    zb = _make_zip([], [], [])
    meta = _meta(period, zb)
    # corrupt sha
    meta.sha256 = "0" * 64
    guard = ReadOnlyArchive(FakeBackend(zb, meta))
    entry = verify_period_archive(guard, period)
    assert entry["result"] == "failed"


def test_original_and_parsed_date_preservation():
    period = "2011-Q2"
    # temporal failure: transaction date > 1 year after filing
    zb = _make_zip(
        [["A1", "0000000001", "Issuer", "TST", "01-JAN-2023", "", "4", "31-DEC-2022"]],
        [["A1", "0000000002", "Owner"]],
        [["A1", "1", "4", "P", "Common", "10", "5", "A", "D", "01-JAN-2025"]],
    )
    meta = _meta(period, zb)
    guard = ReadOnlyArchive(FakeBackend(zb, meta))
    res = analyze_period(guard, period)
    assert res["affected_record_count"] == 1
    rec = res["affected_records"][0]
    assert rec["original_filing_date"] == "01-JAN-2023"
    assert rec["parsed_filing_date"] == "2023-01-01"
    assert rec["original_transaction_date"] == "01-JAN-2025"
    assert rec["parsed_transaction_date"] == "2025-01-01"
    assert rec["original_period_of_report_date"] == "31-DEC-2022"
    assert rec["parsed_period_of_report_date"] == "2022-12-31"


def test_temporal_and_iso_failures():
    period = "2024-Q1"
    zb = _make_zip(
        [["A1", "0000000001", "Issuer", "TST", "2024-01-02", "", "4", "2023-12-31"]],
        [["A1", "0000000002", "Owner"]],
        [["A1", "1", "4", "P", "Common", "10", "5", "A", "D", "not-a-date"]],
    )
    meta = _meta(period, zb)
    guard = ReadOnlyArchive(FakeBackend(zb, meta))
    res = analyze_period(guard, period)
    assert res["affected_record_count"] == 1
    rec = res["affected_records"][0]
    issues = rec["issues"]
    assert any(i["field"] == "transaction_date" and i["rule"] == "iso_date" for i in issues)


def test_multiple_issues_one_record():
    period = "2024-Q1"
    zb = _make_zip(
        [["A1", "0000000001", "Issuer", "TST", "2024-01-02", "bad-date", "4", "2023-12-31"]],
        [["A1", "0000000002", "Owner"]],
        [["A1", "1", "4", "P", "Common", "10", "5", "A", "D", "bad-date2"]],
    )
    meta = _meta(period, zb)
    guard = ReadOnlyArchive(FakeBackend(zb, meta))
    res = analyze_period(guard, period)
    rec = res["affected_records"][0]
    assert len(rec["issues"]) >= 2


def test_exact_expected_count_reconciliation():
    assert EXPECTED_ISSUE_COUNTS["2011-Q2 temporal"] == 126
    assert EXPECTED_ISSUE_COUNTS["2012-Q2 temporal"] == 137
    assert EXPECTED_ISSUE_COUNTS["transaction_date ISO failures"] == 71
    assert EXPECTED_ISSUE_COUNTS["date_of_orig_submission ISO failures"] == 3


def test_mismatch_handling():
    actual = {"a": 5}
    expected = {"a": 3}
    disc = reconcile_counts(actual, expected)
    assert len(disc) == 1
    assert disc[0]["expected"] == 3
    assert disc[0]["actual"] == 5


def test_no_pii_in_serialized_report():
    period = "2024-Q1"
    zb = _make_zip(
        [["A1", "0000000001", "Issuer", "TST", "2024-01-02", "", "4", "2023-12-31"]],
        [["A1", "0000000002", "Owner"]],
        [["A1", "1", "4", "P", "Common", "10", "5", "A", "D", "not-a-date"]],
    )
    meta = _meta(period, zb)
    guard = ReadOnlyArchive(FakeBackend(zb, meta))
    report = run_diagnostics(guard, [period])
    text = json.dumps(report)
    assert "A1" not in text
    assert "0000000001" not in text
    assert "Owner" not in text
    assert "raw_payload" not in text


def test_no_database_import():
    import ast

    src = Path("scripts/diagnose_sec_date_validation.py").read_text()
    tree = ast.parse(src)

    # The diagnostic script must not import any database-related module.
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                lowered = alias.name.lower()
                assert "database" not in lowered
                assert "neon" not in lowered
                assert "psycopg" not in lowered
                assert "sqlalchemy" not in lowered
                assert "asyncpg" not in lowered
        elif isinstance(node, ast.ImportFrom):
            module = (node.module or "").lower()
            assert "database" not in module
            assert "neon" not in module
            assert "psycopg" not in module
            assert "sqlalchemy" not in module
            assert "asyncpg" not in module

    # No database connection instantiation calls.
    forbidden_calls = {
        "connect",
        "create_engine",
        "create_connection",
        "connect_db",
        "connect_to_database",
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            name = None
            if isinstance(node.func, ast.Name):
                name = node.func.id
            elif isinstance(node.func, ast.Attribute):
                name = node.func.attr
            assert name not in forbidden_calls

    # No database credential environment variables may be read.
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if not (isinstance(func, ast.Attribute) and func.attr == "get"):
            continue
        owner = func.value
        if not (isinstance(owner, ast.Attribute) and owner.attr == "environ"):
            continue
        if not (isinstance(owner.value, ast.Name) and owner.value.id == "os"):
            continue
        if not node.args or not isinstance(node.args[0], ast.Constant):
            continue
        key = str(node.args[0].value).upper()
        assert "DATABASE" not in key
        assert "NEON" not in key
        assert "POSTGRES" not in key
        assert "PG_" not in key

    # Source-level guards for credential/env names and module imports.
    assert "import database" not in src
    assert "from database" not in src
    assert "DATABASE_URL" not in src
    assert "DATABASE_READ_ONLY_URL" not in src


def test_missing_date_values():
    rec = build_diagnostic_record(
        {
            "transaction_type": "non_derivative",
            "filing_date": None,
            "transaction_date": None,
            "date_of_orig_submission": None,
            "is_amendment": False,
            "form_type": "4",
            "raw": {"submission": {"DOCUMENT_TYPE": "4", "FILING_DATE": "", "DATE_OF_ORIG_SUB": "", "PERIOD_OF_REPORT": ""}, "transaction": {"TRANS_FORM_TYPE": "4", "TRANS_DATE": ""}},
        },
        "2024-Q1",
        1,
        [],
    )
    assert rec["parsed_filing_date"] is None
    assert rec["original_filing_date"] == ""


def test_two_digit_year_parser():
    assert parse_sec_date("31-MAR-23") == "2023-03-31"
    assert parse_sec_date("31-MAR-69") == "1969-03-31"


def test_unexpected_long_or_malformed():
    long_val = "X" * 100
    bounded, trunc = _bounded_date(long_val)
    assert trunc is True
    assert len(bounded) == DATE_STRING_LIMIT
    assert _date_format_matched(long_val) == "unrecognized"


def test_bounded_date_empty():
    val, trunc = _bounded_date("")
    assert val == ""
    assert trunc is False


def test_reconcile_mismatch_list():
    disc = reconcile_counts({"x": 1}, {"x": 2, "y": 3})
    assert len(disc) == 2


def test_periods_constant():
    assert "2011-Q2" in DIAGNOSTIC_PERIODS
    assert "2012-Q2" in DIAGNOSTIC_PERIODS


def test_r2_target():
    assert R2_TARGET["bucket"] == "insider-trade-sec-archive"
    assert R2_TARGET["endpoint"].startswith("https://")


def test_get_commit_sha_type():
    assert isinstance(get_commit_sha(), str)


def test_analyze_period_failed():
    period = "2024-Q1"
    zb = _make_zip([], [], [])
    meta = _meta(period, zb)
    guard = ReadOnlyArchive(FakeBackend(zb, meta, bad_meta=True))
    res = analyze_period(guard, period)
    assert res["archive_verified"] is False


def test_run_diagnostics_structure():
    period = "2024-Q1"
    zb = _make_zip([], [], [])
    meta = _meta(period, zb)
    guard = ReadOnlyArchive(FakeBackend(zb, meta))
    report = run_diagnostics(guard, [period])
    assert "periods_inspected" in report
    assert "unique_affected_record_count" in report
    assert "issue_occurrence_counts" in report
    assert "reconciliation" in report
    assert "commit_sha" in report
    assert "r2_target" in report


def test_date_format_matched():
    assert _date_format_matched("2024-01-01") == "%Y-%m-%d"
    assert _date_format_matched("") == "empty"
    assert _date_format_matched(None) is None


def test_is_affected_temporal():
    issues = [{"category": "temporal_inconsistency", "field": "transaction_date", "rule": "within_one_year_of_filing_date", "description": "x"}]
    assert _is_affected("2011-Q2", issues) is True
    assert _is_affected("2024-Q1", issues) is False


def test_is_affected_iso():
    issues = [{"category": "invalid_format", "field": "transaction_date", "rule": "iso_date", "description": "x"}]
    assert _is_affected("2024-Q1", issues) is True


def test_issue_counts_single_pass_no_second_read():
    period = "2024-Q1"
    zb = _make_zip(
        [["A1", "0000000001", "Issuer", "TST", "2024-01-02", "", "4", "2023-12-31"]],
        [["A1", "0000000002", "Owner"]],
        [["A1", "1", "4", "P", "Common", "10", "5", "A", "D", "not-a-date"]],
    )
    meta = _meta(period, zb)

    class CountingBackend(FakeBackend):
        def __init__(self, *a, **k):
            super().__init__(*a, **k)
            self.get_calls = 0

        def get(self, p):
            self.get_calls += 1
            if self.get_calls > 1:
                raise RuntimeError("unexpected second archive read")
            return super().get(p)

    backend = CountingBackend(zb, meta)
    guard = ReadOnlyArchive(backend)
    report = run_diagnostics(guard, [period])
    assert backend.get_calls == 1
    assert report["issue_occurrence_counts"]["transaction_date ISO failures"] == 1


def test_archive_failure_not_successful_zero():
    period = "2024-Q1"
    zb = _make_zip([], [], [])
    meta = _meta(period, zb)
    guard = ReadOnlyArchive(FakeBackend(zb, meta, bad_meta=True))
    res = analyze_period(guard, period)
    assert res["archive_verified"] is False
    assert res.get("error")
    report = run_diagnostics(guard, [period])
    assert period in report["periods_failed"][0]["period"] if report["periods_failed"] else False
    assert period not in report["periods_inspected"]


def test_reconciliation_mismatch_nonzero_exit(monkeypatch, tmp_path):
    from scripts.diagnose_sec_date_validation import main

    period = "2024-Q1"
    zb = _make_zip([], [], [])
    meta = _meta(period, zb)

    monkeypatch.setattr(
        "scripts.diagnose_sec_date_validation.S3SECArchive",
        lambda **kw: FakeBackend(zb, meta),
    )
    monkeypatch.setenv("R2_READ_ONLY_ACCESS_KEY_ID", "key")
    monkeypatch.setenv("R2_READ_ONLY_SECRET_ACCESS_KEY", "secret")
    monkeypatch.setenv("R2_BUCKET_NAME", "insider-trade-sec-archive")
    monkeypatch.setenv("R2_ENDPOINT", "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com")
    out = tmp_path / "report.json"
    rc = main(["--periods", period, "--json-output", str(out)])
    assert rc == 1


def test_matching_counts_require_all_periods_pass():
    period = "2024-Q1"
    zb = _make_zip([], [], [])
    meta = _meta(period, zb)
    guard = ReadOnlyArchive(FakeBackend(zb, meta))
    # counts all zero; expected all zero to match
    expected = {"2011-Q2 temporal": 0, "2012-Q2 temporal": 0, "transaction_date ISO failures": 0, "date_of_orig_submission ISO failures": 0}
    report = run_diagnostics(guard, [period], expected_counts=expected)
    # all periods pass
    assert report["periods_failed"] == []
    assert report["reconciliation"]["matches"] is True


def test_temporal_classification_unresolved():
    period = "2024-Q1"
    zb = _make_zip([], [], [])
    meta = _meta(period, zb)
    guard = ReadOnlyArchive(FakeBackend(zb, meta))
    report = run_diagnostics(guard, [period])
    for c in report["classifications"]:
        assert c["classification"] != "Confirmed validation-rule defect"
    temporal = [c for c in report["classifications"] if "One-sided" in c["finding"]][0]
    assert temporal["classification"] == "Unresolved policy question / candidate validation defect"


def test_readonly_safeguards_remain():
    from scripts.diagnose_sec_date_validation import self_check

    assert self_check() == 0
    backend = FakeBackend(b"x", _meta("2024-Q1", b"x"))
    guard = ReadOnlyArchive(backend)
    for op in ("put", "delete_incomplete_archive", "delete_object", "_get_client"):
        with pytest.raises(Exception):
            getattr(guard, op)


def test_failed_period_exit_not_masked_by_matching_counts(monkeypatch, tmp_path, capsys):
    from scripts.diagnose_sec_date_validation import main, EXPECTED_ISSUE_COUNTS

    period = "2024-Q1"
    zb = _make_zip([], [], [])
    meta = _meta(period, zb)

    # Make reconciliation match by aligning expected counts with the zero
    # counts produced when the period fails to verify.
    zero_expected = {key: 0 for key in EXPECTED_ISSUE_COUNTS}
    monkeypatch.setattr(
        "scripts.diagnose_sec_date_validation.EXPECTED_ISSUE_COUNTS",
        zero_expected,
    )

    monkeypatch.setattr(
        "scripts.diagnose_sec_date_validation.S3SECArchive",
        lambda **kw: FakeBackend(zb, meta, bad_meta=True),
    )
    monkeypatch.setenv("R2_READ_ONLY_ACCESS_KEY_ID", "key")
    monkeypatch.setenv("R2_READ_ONLY_SECRET_ACCESS_KEY", "secret")
    monkeypatch.setenv("R2_BUCKET_NAME", "insider-trade-sec-archive")
    monkeypatch.setenv("R2_ENDPOINT", "https://bbabea79bc1f5e9865bfc12028351374.r2.cloudflarestorage.com")

    out = tmp_path / "report.json"
    rc = main(["--periods", period, "--json-output", str(out)])

    assert rc == 1
    report = json.loads(out.read_text())
    assert report["periods_failed"]
    assert report["reconciliation"]["matches"] is True

    captured = capsys.readouterr()
    combined = captured.out + captured.err
    assert "OVERALL: FAIL" in combined
