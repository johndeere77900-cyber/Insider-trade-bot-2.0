# Requirement Ledger — SEC Insider Trade Bot 2.0

Statuses: VERIFIED, IMPLEMENTED, TESTED, NOT_VERIFIED, BLOCKED, REQUIRES OWNER AUTHORIZATION.

## R1 sec_acquisition
- Expected: quarterly acquisition 2006-Q1..latest, retry/timeout/rate-limit, idempotent, provenance.
- Existing: `data/sec_dataset_pipeline.py`, `ingestion/sec_client.py`, workflows historical-sec-backfill/smoke.
- Missing: full 83-period verification evidence (only 2/83 raw verified); continuous amendment monitoring unverified.
- Deps: R2 read-only creds.
- Tests: `tests/test_sec_data.py`, `test_sec_archive.py`, `test_sec_production_readiness.py`.
- Verification: r2-readonly-verification.yml all periods.
- Status: NOT_VERIFIED.

## R2 historical_r2_archives
- Expected: all 83 periods raw ZIP+manifest checksum/CRC.
- Existing: S3SECArchive, verify_r2_readonly.py.
- Missing: 81/83 periods unverified evidence.
- Status: NOT_VERIFIED.

## R3 provenance_and_integrity
- Expected: 83 provenance + 83 ingestion-state records, unique constraint.
- Existing: verified via archive-pointer-reconciliation run 53174358729.
- Status: VERIFIED.

## R4 normalization_and_data_quality
- Expected: validated records, ISO dates, temporal consistency.
- Existing: normalize_bulk_record, validate_bulk_record, normalized archive export.
- Missing: 71 tx-date + 3 submission-date ISO failures + 263 temporal inconsistencies unresolved; normalized archives absent.
- Status: FAIL (code-level) / BLOCKED (production data).

## R5 neon_operational_storage
- Expected: read-only storage health, retention 24 months.
- Existing: neon-storage-readonly.yml (local only, not on main).
- Missing: workflow registration on default branch.
- Status: BLOCKED (owner action).

## R6 market_data_integration
- Expected: FMP OHLCV historical, retry, coverage.
- Existing: FMPMarketDataProvider with retry + adj-prefixed mapping.
- Verified: run 53183593815 (HTTP 200, 4 records).
- Status: VERIFIED (provider-level; full historical coverage NOT_VERIFIED).

## R7 corporate_action_handling
- Expected: splits/dividends/tickers/mergers/delistings.
- Existing: FMPCorporateActionsProvider + storage.
- Verified: run 53185402343 (5 splits, 5 dividends).
- Status: VERIFIED (provider-level; historical coverage NOT_VERIFIED).

## R8 point_in_time_correctness
- Expected: strict PIT, no look-ahead, adversarial tests.
- Existing: research/point_in_time.py (315 lines).
- Tests: test_point_in_time_and_features.py.
- Status: TESTED (local) / NOT_VERIFIED (production evidence).

## R9 research_dataset
- Expected: reproducible dataset, transaction classification.
- Existing: features/dataset.py, research modules.
- Status: TESTED (local) / NOT_VERIFIED.

## R10 model_evaluation
- Expected: walk-forward, holdout, calibration, baselines.
- Existing: models/evaluation.py (608 lines).
- Status: TESTED (local) / NOT_VERIFIED (no real holdout metrics).

## R11 risk_engine
- Expected: position sizing, exposure, NO_TRADE first-class.
- Existing: decisions/engine.py, risk/.
- Status: TESTED (local) / NOT_VERIFIED.

## R12 no_trade_behaviour
- Expected: explicit NO_TRADE, fail closed.
- Existing: decisions/engine.py.
- Status: TESTED (local) / NOT_VERIFIED.

## R13 paper_trading
- Expected: full simulated lifecycle, restart recovery.
- Existing: trading/paper_simulator.py (344 lines).
- Status: TESTED (local) / NOT_VERIFIED.

## R14 monitoring_and_recovery
- Expected: health checks, alerts, recovery procedures.
- Existing: monitoring/health.py.
- Status: TESTED (local) / NOT_VERIFIED.

## R15 security_and_permissions
- Expected: read-only guards, secret masking.
- Verified: run 53174358729.
- Status: VERIFIED.

## R16 ci_and_regression_tests
- Expected: all tests pass.
- Verified: 1134 passed, 14 skipped.
- Status: VERIFIED.

## R17 end_to_end_verification
- Expected: full pipeline integration.
- Existing: tests/test_sec_historical_orchestrator_integration.py etc.
- Status: NOT_VERIFIED (no production E2E evidence).

## FMP provider sub-requirements
- Retry: simplified (done).
- adj-prefixed mapping: preserved (done).
- no-adj-fallback: preserved as code path (removed adjusted_* from raw OHLC) + documented (done).
- Secret masking: existing.
- Batch: not supported (by design, NotImplementedError).

## Branch reconciliation record (2027-01-01)
- Feature branch: `freebuff/946841c9cd36bde4956f1c4b`.
- Reconciled HEAD (final, pushed): `09ee7ae3ded03c5375069b99ab2f173350fc8857` (merge of remote report-persistence commits 27fffc0 into a56b638).
- Preserved from main line (`35933f4`): FMP retry simplification and no-adj-fallback safety contract; requirement ledger and progress resume file.
- Preserved from feature line (`20d9a25`, `5c11bb5`): updated commit_sha (794fac3) in corporate-actions and FMP verification reports.
- No requirement status changed by reconciliation. Remote `main` (`8784826...`) untouched; no force-push/reset/revert.
- Tests: 1134 passed, 14 skipped (full suite); 37 passed, 6 skipped (FMP + corporate actions).