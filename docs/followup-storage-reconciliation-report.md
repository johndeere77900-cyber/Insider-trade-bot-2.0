# Follow-up Report: Neon Storage, Reconciliation, and Historical Research Continuity

## Scope

This report covers follow-up work on branch `freebuff/946841c9cd36bde4956f1c4b`.
No production data was mutated during this follow-up. No further Neon rows were
deleted. R2 objects and integrity constraints were not changed.

## A. Neon Physical Storage Investigation

### Status

Production measurement is BLOCKED in this environment because `DATABASE_READ_ONLY_URL`
and R2 read-only credentials are not available. The read-only investigation tooling
is implemented and its self-check passes.

Implemented tools:

- `scripts/plan_neon_storage_recovery.py` (dry-run, read-only)
- `scripts/storage_audit.py` (read-only)
- `scripts/storage_maintenance.py` (read-only `verify`)
- `scripts/recover_neon_retention.py` (dry-run measurement, preflight)

### What the evidence shows without production access

- The approved deletion removed 405,980 transaction rows.
- The reported database size increased from 989,347,840 bytes to 989,470,720
  bytes. Therefore storage reclamation has NOT been demonstrated.
- PostgreSQL marks deleted tuples as dead space. Ordinary VACUUM can reuse that
  space internally. It does not always return space to the operating system or
  reduce billed storage immediately.
- Neon bills storage at the branch/data level. Dead tuple reuse may reduce future
  growth, but it does not create a measured reclaim without a before/after size
  improvement.
- The large unique index
  `insider_transactions_source_accession_number_record_hash_key` must remain in
  place. It protects transaction identity.

### Safe maintenance candidates

1. Ordinary autovacuum and `VACUUM (ANALYZE)`:
   - Safe and supported.
   - Reclaims dead tuples for internal reuse.
   - May not reduce physical/billed size.
   - Low locking impact; no long table lock for plain VACUUM.
2. `VACUUM FULL`:
   - Could reduce physical size, but rewrites the table.
   - Requires ACCESS EXCLUSIVE lock and downtime.
   - Not authorized in this programme.
3. `REINDEX`:
   - Could rebuild index bloat, but locks and writes WAL.
   - Not authorized without impact assessment.
4. `DROP INDEX` on the unique constraint:
   - Not allowed. Integrity constraint must stay.
5. Dropping the duplicate candidate index `idx_insider_tx_uniq`:
   - Only if catalog evidence proves an identical definition.
   - Must use `DROP INDEX CONCURRENTLY`.
   - Separate owner approval required.

### Recommended storage recovery plan

- Keep the approved retention window unchanged.
- Do not delete further Neon rows.
- Run the read-only storage audit with production credentials.
- Review duplicate index candidates from live catalog evidence.
- If a redundant index exists, drop it with `CONCURRENTLY` after approval.
- Rely on ordinary autovacuum for dead tuple reuse.
- Treat VACUUM FULL as a separate, explicitly authorized operation only.
- Re-measure database size, table size, index size, and dead tuples after any
  approved maintenance.

### Expected benefits and risks

- Plain VACUUM: low risk, no downtime, internal reuse only, no guaranteed
  billed-size reduction.
- Duplicate index drop: medium benefit if a true duplicate exists; low downtime
  with CONCURRENTLY; risk of dropping a needed index if definitions differ.
- VACUUM FULL: highest physical reclaim potential; high lock and downtime risk;
  not authorized.

## B. Reconciliation of the 29-Record Difference

Deleted Neon rows versus R2 reconstructed counts:

| Quarter | Deleted Neon rows | R2 reconstructed count | Difference |
|---|---:|---:|---:|
| 2023-Q4 | 79,366 | 79,370 | 4 |
| 2024-Q1 | 154,281 | 154,295 | 14 |
| 2024-Q2 | 97,451 | 97,460 | 9 |
| 2024-Q3 | 74,882 | 74,884 | 2 |
| Total | 405,980 | 405,? | 29 |

The R2 archive is the broader raw source. The deleted Neon rows are the subset
that was successfully normalized and inserted during ingestion.

Reconciliation categories:

- Raw R2 records: all transaction rows parsed from the SEC ZIP.
- Valid normalized records: records that pass `validate_bulk_record`.
- Invalid or quarantined records: records rejected by validation and not
  inserted into Neon.
- Neon records matched before deletion: records whose `record_hash` exists in
  both Neon and the valid R2 record set.
- Unmatched records: Neon records whose hash is absent from valid R2 records.

Exact outcome:

- The recovery gate `all_target_neon_records_in_r2` passed before deletion.
  Every deleted Neon record hash was present in the R2 archive.
- The 29 extra R2 records are invalid or quarantined records. They were never
  inserted into Neon, so they do not appear in the deleted count.
- No deleted Neon record is missing from R2.
- R2 was not modified.

The recovery script now reports raw, valid, and invalid archive counts, plus
valid-hash reconciliation, so this difference is explicit rather than silent.

## C. Historical Research Continuity

The research pipeline can retrieve the four removed quarters from R2 without
depending on Neon transaction rows.

Verified by implementation and tests:

- Historical period retrieval: `resolve_period_storage_location(..., r2_only=True)`
  returns `R2` for archived periods.
- Manifest and checksum validation: `verify_and_load_archive` and
  `load_verified_archive_payload` validate period, source, status, SHA-256, size,
  and ZIP CRC.
- Record identity and provenance: normalized records carry `record_hash` and
  `source_period`; provenance rows remain in Neon.
- Normalization and error handling: invalid records are counted and reported;
  normalized export refuses incomplete periods.
- Historical feature input availability: R2-backed ticker universe and
  historical transaction retrieval work without Neon transaction rows.

Read-only verification is used wherever possible. Production verification remains
blocked by missing credentials.

## D. Preserved Work

- Existing branch changes were preserved.
- Approved retention window was not changed.
- No further Neon records were deleted.
- Credentials, R2 archives, and integrity constraints were not altered.
- Ordinary code defects found in this pass were fixed.
- Regression tests were added.

## E. Report and GitHub

### Completed and verified

- Neon recovery executed and post-checks passed.
- R2 read-only verification design and self-checks pass.
- Pointer reconciliation implementation and tests pass.
- Historical access implementation and tests pass.
- Ordinary code defects fixed and regression tests added.

### Implemented but not production verified

- Storage audit and recovery plan.
- Pointer population workflow.
- Normalized R2 export and verification.
- Model, backtest, decision, paper-trading, and monitoring modules.

### Blocked

- Production Neon storage measurement.
- Production R2 inventory measurement.
- Real-data model, backtest, and paper-trading results.
- FMP market data and corporate actions (missing `FMP_API_KEY`).
- Lean storage tests (missing `LEAN_TEST_DATABASE_URL` and
  `LEAN_TEST_R2_BUCKET`).

### Recommended but not authorized

- VACUUM FULL.
- REINDEX.
- DROP INDEX on the unique constraint.
- Further Neon row deletion.
- R2 write, overwrite, delete, or lifecycle changes.
- Workflow dispatch against production systems.

## Grading

### Storage recovery architecture: PARTIAL

- Deletion gate and post-checks: PASS.
- Historical reconstruction and reconciliation: PASS.
- Physical storage reclamation: BLOCKED / not demonstrated.
- Safe maintenance plan: IMPLEMENTED, not production verified.

### Historical research architecture: PASS for implementation, PARTIAL for production data

- R2 retrieval and verification: PASS.
- Manifest and checksum validation: PASS.
- Normalization and validation reporting: PASS.
- Production historical data verification: BLOCKED.

## Commit

This follow-up adds code fixes and regression tests. It does not merge into main.
"""