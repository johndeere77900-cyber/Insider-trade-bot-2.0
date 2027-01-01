"""Regression tests for normalized export validation diagnostics.

All fixtures are synthetic. They prove that rejected periods stay rejected,
diagnostics explain the rejection with safe aggregated data only, and valid
records keep producing the same normalized output.
"""

from __future__ import annotations

import hashlib
import io
import json
import zipfile

import pytest

from archive.filesystem import FilesystemSECArchive
from archive.interface import ArchiveMetadata
from archive.normalized import (
    FilesystemNormalizedArchive,
    NormalizedRecordValidationError,
    build_normalized_parquet,
)
from archive.normalized_export import run_normalized_archive_export
from data.sec_dataset_pipeline import (
    normalize_bulk_record,
    parse_dataset_zip,
    parse_sec_date,
    summarize_validation_diagnostics,
    validate_bulk_record,
)


def _zip_bytes(
    submission_rows,
    owner_rows,
    transaction_rows,
):
    def _tsv(header, rows):
        lines = ["\t".join(header)]
        for row in rows:
            lines.append("\t".join(row))
        return "\n".join(lines) + "\n"

    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(
            "SUBMISSION.tsv",
            _tsv(
                [
                    "ACCESSION_NUMBER",
                    "ISSUERCIK",
                    "ISSUERNAME",
                    "ISSUERTRADINGSYMBOL",
                    "FILING_DATE",
                    "DATE_OF_ORIG_SUB",
                    "DOCUMENT_TYPE",
                ],
                submission_rows,
            ),
        )
        archive.writestr(
            "REPORTINGOWNER.tsv",
            _tsv(
                [
                    "ACCESSION_NUMBER",
                    "RPTOWNERCIK",
                    "RPTOWNERNAME",
                    "RPTOWNER_TITLE",
                    "RPTOWNER_RELATIONSHIP",
                ],
                owner_rows,
            ),
        )
        archive.writestr(
            "NONDERIV_TRANS.tsv",
            _tsv(
                [
                    "ACCESSION_NUMBER",
                    "NONDERIV_TRANS_SK",
                    "SECURITY_TITLE",
                    "TRANS_DATE",
                    "TRANS_FORM_TYPE",
                    "TRANS_CODE",
                    "TRANS_SHARES",
                    "TRANS_PRICEPERSHARE",
                    "TRANS_ACQUIRED_DISP_CD",
                    "DIRECT_INDIRECT_OWNERSHIP",
                    "NATURE_OF_OWNERSHIP",
                ],
                transaction_rows,
            ),
        )
    return buffer.getvalue()


def _valid_zip():
    return _zip_bytes(
        [
            [
                "acc-valid-001",
                "0000320193",
                "Example Inc.",
                "AAPL",
                "31-MAR-2023",
                "",
                "4",
            ],
            [
                "acc-valid-002",
                "0000320193",
                "Example Inc.",
                "AAPL",
                "31-MAR-2023",
                "15-MAR-2023",
                "4/A",
            ],
        ],
        [
            ["acc-valid-001", "0001801061", "Synthetic Owner One", "Officer", "Officer"],
            ["acc-valid-002", "0001801061", "Synthetic Owner One", "Officer", "Officer"],
            ["acc-valid-002", "0001801062", "Synthetic Owner Two", "10% Owner", "10% Owner"],
        ],
        [
            [
                "acc-valid-001",
                "5001",
                "Common Stock",
                "30-MAR-2023",
                "4",
                "P",
                "0",
                "0",
                "A",
                "D",
                "",
            ],
            [
                "acc-valid-002",
                "5002",
                "Common Stock",
                "28-MAR-2023",
                "4/A",
                "S",
                "500.0",
                "46.00",
                "D",
                "I",
                "By Trust",
            ],
        ],
    )


def _invalid_zip():
    return _zip_bytes(
        [
            [
                "acc-sensitive-001",
                "0000320193",
                "Example Inc.",
                "AAPL",
                "31-MAR-2023",
                "",
                "4",
            ]
        ],
        [
            [
                "acc-sensitive-001",
                "0009998887",
                "SENSITIVE INSIDER NAME",
                "Officer",
                "Officer",
            ]
        ],
        [
            [
                "acc-sensitive-001",
                "5001",
                "Common Stock",
                "30-MAR-2023",
                "4",
                "P",
                "1000",
                "50.0",
                "A",
                "D",
                "",
            ],
            [
                "acc-sensitive-001",
                "5002",
                "Common Stock",
                "2023/13/40",
                "4",
                "BADCODE",
                "not-a-number",
                "50.0",
                "A",
                "D",
                "",
            ],
        ],
    )


def _meta(zip_payload: bytes) -> ArchiveMetadata:
    return ArchiveMetadata(
        period="2006-Q1",
        source="SEC",
        source_url="https://www.sec.gov/files/2006q1_form345.zip",
        sha256=hashlib.sha256(zip_payload).hexdigest(),
        retrieved_at="2026-12-01T00:00:00+00:00",
        archive_path="2006-Q1.zip",
        validation_status="validated",
        file_size_bytes=len(zip_payload),
    )


def _raw_record(**overrides):
    base = {
        "accession_number": "acc-raw-001",
        "issuer_cik": "0000320193",
        "issuer_name": "Example Inc.",
        "ticker": "AAPL",
        "reporting_owner_name": "Synthetic Owner",
        "reporting_owner_cik": "0001801061",
        "transaction_date": "2023-03-30",
        "filing_date": "2023-03-31",
        "transaction_code": "P",
        "security_title": "Common Stock",
        "shares": "1000",
        "price_per_share": "50.0",
        "transaction_type": "non_derivative",
        "acquired_disposed": "A",
        "direct_indirect": "D",
        "ownership_nature": None,
        "source_url": "https://www.sec.gov/files/2006q1_form345.zip",
        "is_amendment": False,
        "date_of_orig_submission": None,
        "raw": {"transaction": {"TRANS_SHARES": "1000"}},
        "record_hash": "hash-001",
        "form_type": "4",
    }
    base.update(overrides)
    return base


def test_invalid_input_remains_rejected_with_sanitized_diagnostics(tmp_path):
    source_backend = FilesystemSECArchive(base_path=str(tmp_path / "source"))
    normalized_backend = FilesystemNormalizedArchive(base_path=str(tmp_path / "normalized"))
    zip_payload = _invalid_zip()
    meta = _meta(zip_payload)
    source_backend.put("2006-Q1", zip_payload, meta)

    report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q1",
        dry_run=True,
        archive_backend=source_backend,
        normalized_archive_backend=normalized_backend,
        report_path=str(tmp_path / "report.json"),
    )

    period = report["periods"][0]
    assert report["success"] is True
    assert report["overall_status"] == "PASS"
    assert report["periods_eligible_for_conversion"] == 1
    assert report["periods_with_invalid_records"] == 1
    assert period["status"] == "eligible"
    assert period["source_verified"] is True
    assert period.get("error") is None
    assert period.get("quarantined_record_count") == 1
    assert not normalized_backend.exists("2006-Q1")

    diagnostics = period["validation_diagnostics"]
    assert diagnostics["total_records"] == 2
    assert diagnostics["valid_records"] == 1
    assert diagnostics["invalid_records"] == 1
    assert diagnostics["issue_category_counts"]["invalid_format"] == 1
    assert diagnostics["issue_category_counts"]["invalid_value"] == 1
    assert diagnostics["issue_category_counts"]["numeric_conversion"] == 1
    assert diagnostics["field_counts"]["transaction_date"] == 1
    assert diagnostics["field_counts"]["transaction_code"] == 1
    assert diagnostics["field_counts"]["shares"] == 1
    assert diagnostics["rule_counts"]["iso_date"] == 1
    assert diagnostics["rule_counts"]["not_a_number"] == 1
    assert 1 <= len(diagnostics["examples"]) <= diagnostics["examples_limit"]

    serialized = json.dumps(diagnostics)
    for sensitive in (
        "SENSITIVE INSIDER NAME",
        "0009998887",
        "acc-sensitive-001",
        "2023/13/40",
        "BADCODE",
        "not-a-number",
        "require incomplete export",
    ):
        assert sensitive not in serialized


def test_valid_input_produces_same_normalized_output_and_no_diagnostics():
    zip_payload = _valid_zip()
    meta = _meta(zip_payload)
    first_parquet, first_manifest = build_normalized_parquet(
        "2006-Q1",
        zip_payload,
        meta,
        source_zip_object_key=meta.archive_path,
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_payload),
        source_identity=meta.source_url,
    )
    second_parquet, second_manifest = build_normalized_parquet(
        "2006-Q1",
        zip_payload,
        meta,
        source_zip_object_key=meta.archive_path,
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_payload),
        source_identity=meta.source_url,
    )

    assert first_parquet == second_parquet
    assert first_manifest.row_count == 2
    assert second_manifest.row_count == 2
    assert first_manifest.parquet_sha256 == second_manifest.parquet_sha256

    import pyarrow.parquet as pq

    table = pq.read_table(io.BytesIO(first_parquet))
    rows = sorted(table.to_pylist(), key=lambda row: row["record_hash"])
    assert len(rows) == 2
    amounts = sorted(row["shares"] for row in rows)
    assert amounts == [0.0, 500.0]
    assert all(row["source_period"] == "2006-Q1" for row in rows)
    amendments = [row for row in rows if row["is_amendment"]]
    assert len(amendments) == 1
    assert amendments[0]["date_of_orig_submission"] == "2023-03-15"
    assert amendments[0]["form_type"] == "4/A"

    # Multiple reporting owners must be preserved in raw payload without
    # arbitrary single-owner attribution.
    amended_raw = json.loads(amendments[0]["raw_payload_json"])
    assert len(amended_raw["all_owners"]) == 2
    assert amendments[0]["reporting_owner_name"] is None


def test_valid_period_has_no_validation_diagnostics(tmp_path):
    source_backend = FilesystemSECArchive(base_path=str(tmp_path / "source"))
    normalized_backend = FilesystemNormalizedArchive(base_path=str(tmp_path / "normalized"))
    zip_payload = _valid_zip()
    meta = _meta(zip_payload)
    source_backend.put("2006-Q1", zip_payload, meta)

    report = run_normalized_archive_export(
        "2006-Q1",
        "2006-Q1",
        dry_run=True,
        archive_backend=source_backend,
        normalized_archive_backend=normalized_backend,
        report_path=str(tmp_path / "report.json"),
    )

    period = report["periods"][0]
    assert report["success"] is True
    assert period["status"] == "eligible"
    assert period["validation_diagnostics"] is None
    assert not normalized_backend.exists("2006-Q1")


@pytest.mark.parametrize(
    "shares_input,price_input,expected_shares,expected_price",
    [
        (None, "", None, None),
        ("", "   ", None, None),
        ("0", "0.0", 0.0, 0.0),
        ("1000", "45.50", 1000.0, 45.5),
        ("-5", "-2.5", -5.0, -2.5),
    ],
)
def test_numeric_conversion_distinguishes_missing_zero_signed(
    shares_input, price_input, expected_shares, expected_price
):
    raw = _raw_record(shares=shares_input, price_per_share=price_input)
    normalized = normalize_bulk_record(raw)

    assert normalized.shares == expected_shares
    assert normalized.price_per_share == expected_price
    assert normalized.numeric_conversion_issues == []
    assert normalized.raw_payload == raw["raw"]

    result = validate_bulk_record(normalized)
    # Negative values are permitted by the SEC source-field semantics
    # (NUMBER(16,2), no non-negativity constraint; as-filed signed data),
    # so missing/zero/positive/signed values are all valid here.
    assert result.is_valid is True
    assert result.issues == []


@pytest.mark.parametrize(
    "value,expected_category,expected_rule",
    [
        ("not-a-number", "invalid_numeric_string", "not_a_number"),
        ("1,000", "invalid_numeric_string", "not_a_number"),
        ("N/A", "invalid_numeric_string", "not_a_number"),
        ("NaN", "unsupported_numeric_format", "non_finite_number"),
        ("inf", "unsupported_numeric_format", "non_finite_number"),
        (True, "unsupported_numeric_format", "boolean_not_numeric"),
    ],
)
def test_malformed_and_unsupported_numeric_values_are_rejected(
    value, expected_category, expected_rule
):
    raw = _raw_record(shares=value)
    normalized = normalize_bulk_record(raw)

    assert normalized.shares is None
    assert normalized.numeric_conversion_issues
    issue = normalized.numeric_conversion_issues[0]
    assert issue["field"] == "shares"
    assert issue["category"] == expected_category
    assert issue["rule"] == expected_rule
    assert str(value) not in issue["description"]
    assert normalized.raw_payload == raw["raw"]

    result = validate_bulk_record(normalized)
    assert result.is_valid is False
    assert any(
        item.category == "numeric_conversion"
        and item.field == "shares"
        and item.rule == expected_rule
        for item in result.issues
    )


@pytest.mark.parametrize(
    "field_name,value,expected_number,expected_valid",
    [
        # shares: positive, zero, negative (signed, permitted), malformed
        ("shares", "1000", 1000.0, True),
        ("shares", "0", 0.0, True),
        ("shares", "-5", -5.0, True),
        ("shares", "not-a-number", None, False),
        ("shares", "NaN", None, False),
        ("shares", "", None, True),
        # price_per_share: positive, zero, negative (signed, permitted), malformed
        ("price_per_share", "45.50", 45.5, True),
        ("price_per_share", "0.0", 0.0, True),
        ("price_per_share", "-2.5", -2.5, True),
        ("price_per_share", "1,000", None, False),
        ("price_per_share", "inf", None, False),
        ("price_per_share", "   ", None, True),
    ],
)
def test_signed_numeric_values_are_permitted_by_sec_source_semantics(
    field_name, value, expected_number, expected_valid
):
    raw = _raw_record(**{field_name: value})
    normalized = normalize_bulk_record(raw)

    assert getattr(normalized, field_name) == expected_number
    if expected_valid:
        assert normalized.numeric_conversion_issues == []
    else:
        assert normalized.numeric_conversion_issues
        assert normalized.numeric_conversion_issues[0]["field"] == field_name
    assert normalized.raw_payload == raw["raw"]

    result = validate_bulk_record(normalized)
    assert result.is_valid is expected_valid
    if not expected_valid:
        assert any(
            item.category == "numeric_conversion" and item.field == field_name
            for item in result.issues
        )


@pytest.mark.parametrize(
    "input_date,expected",
    [
        ("31-MAR-2023", "2023-03-31"),
        ("2023-03-31", "2023-03-31"),
        ("20230331", "2023-03-31"),
        ("31-MAR-23", "2023-03-31"),
        ("", None),
        (None, None),
    ],
)
def test_historical_sec_date_representations_remain_supported(input_date, expected):
    assert parse_sec_date(input_date) == expected


def test_invalid_date_representation_is_rejected_with_format_issue():
    raw = _raw_record(transaction_date="31/03/2023")
    normalized = normalize_bulk_record(raw)
    result = validate_bulk_record(normalized)

    assert result.is_valid is False
    assert any(
        issue.category == "invalid_format"
        and issue.field == "transaction_date"
        and issue.rule == "iso_date"
        for issue in result.issues
    )


def test_missing_optional_vs_required_fields():
    optional_missing = normalize_bulk_record(
        _raw_record(
            ticker=None,
            security_title=None,
            transaction_code=None,
            shares="",
            price_per_share="",
            acquired_disposed=None,
            ownership_type=None,
            ownership_nature=None,
        )
    )
    result = validate_bulk_record(optional_missing)
    assert result.is_valid is True
    assert result.issues == []

    required_missing = normalize_bulk_record(
        _raw_record(
            accession_number="",
            issuer_cik="",
            source_url="",
            raw={},
        )
    )
    required_result = validate_bulk_record(required_missing)
    assert required_result.is_valid is False
    missing_fields = {
        issue.field
        for issue in required_result.issues
        if issue.category == "missing_required_field"
    }
    assert {"accession_number", "issuer_cik", "source_url", "raw_payload"} <= missing_fields


def test_missing_reporting_owner_identity_rejected():
    normalized = normalize_bulk_record(
        _raw_record(
            reporting_owner_name=None,
            reporting_owner_cik=None,
            raw={"transaction": {"TRANS_SHARES": "1000"}},
        )
    )
    result = validate_bulk_record(normalized)
    assert result.is_valid is False
    assert any(
        issue.category == "missing_required_field"
        and issue.field == "reporting_owner_identity"
        for issue in result.issues
    )


def test_invalid_transaction_fields_rejected():
    normalized = normalize_bulk_record(
        _raw_record(
            transaction_code="ZZZ",
            acquired_disposed="X",
            direct_indirect="Q",
        )
    )
    result = validate_bulk_record(normalized)
    assert result.is_valid is False
    invalid_fields = {
        issue.field for issue in result.issues if issue.category == "invalid_value"
    }
    assert invalid_fields == {"transaction_code", "acquired_disposed", "ownership_type"}


def test_multiple_owners_and_amendments_via_parser_validate():
    records = list(parse_dataset_zip(_valid_zip()))
    assert len(records) == 2
    normalized = [normalize_bulk_record(record) for record in records]
    assert all(validate_bulk_record(record).is_valid for record in normalized)
    amended = [record for record in normalized if record.is_amendment]
    assert len(amended) == 1
    assert amended[0].raw_payload["all_owners"]
    assert amended[0].reporting_owner_cik is None


def test_diagnostics_are_bounded_and_sanitized():
    records = []
    for index in range(4):
        normalized = normalize_bulk_record(
            _raw_record(
                accession_number=f"acc-sensitive-{index}",
                reporting_owner_name=f"SENSITIVE OWNER {index}",
                reporting_owner_cik=f"00099900{index}",
                issuer_cik="",
                transaction_code="BAD",
                shares="not-a-number",
                transaction_date="31/03/2023",
            )
        )
        results = validate_bulk_record(normalized)
        records.append(results.issues)

    diagnostics = summarize_validation_diagnostics(
        total_records=4,
        valid_records=0,
        invalid_record_issues=records,
        max_examples=2,
    )
    assert diagnostics["total_records"] == 4
    assert diagnostics["valid_records"] == 0
    assert diagnostics["invalid_records"] == 4
    assert diagnostics["issue_category_counts"]["missing_required_field"] == 4
    assert diagnostics["issue_category_counts"]["invalid_value"] == 4
    assert diagnostics["issue_category_counts"]["numeric_conversion"] == 4
    assert diagnostics["issue_category_counts"]["invalid_format"] == 4
    assert len(diagnostics["examples"]) == 2
    assert diagnostics["examples_limit"] == 2
    assert diagnostics["examples_truncated"] is True

    serialized = json.dumps(diagnostics)
    for index in range(4):
        assert f"acc-sensitive-{index}" not in serialized
        assert f"SENSITIVE OWNER {index}" not in serialized
        assert f"00099900{index}" not in serialized
    assert "BAD" not in serialized
    assert "not-a-number" not in serialized
    assert "31/03/2023" not in serialized


def test_direct_build_quarantines_with_diagnostics():
    zip_payload = _invalid_zip()
    meta = _meta(zip_payload)
    parquet_bytes, manifest = build_normalized_parquet(
        "2006-Q1",
        zip_payload,
        meta,
        source_zip_object_key=meta.archive_path,
        source_zip_sha256=meta.sha256,
        source_zip_size_bytes=len(zip_payload),
        source_identity=meta.source_url,
    )
    assert manifest.row_count == 1
    assert manifest.source_record_count == 2
    assert manifest.valid_record_count == 1
    assert manifest.quarantined_record_count == 1
    diagnostics = manifest.validation_diagnostics
    assert diagnostics is not None
    assert diagnostics["total_records"] == 2
    assert diagnostics["valid_records"] == 1
    assert diagnostics["invalid_records"] == 1
