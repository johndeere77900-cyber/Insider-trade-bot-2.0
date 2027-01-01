# Follow-up Report: Neon Storage, Reconciliation, and Historical Research Continuity

## Scope

This report covers follow-up work on branch `freebuff/946841c9cd36bde4956f1c4b`.
No production data was mutated during this follow-up except the approved retention
recovery already recorded. No further Neon rows were deleted. R2 objects and
integrity constraints were not changed.

## A. Neon Physical Storage Investigation

### Status

Production measurement is available through the recovery artifact and the new
read-only workflow, but live re-measurement is still operator-controlled.
`DATABASE_READ_ONLY_URL` and R2 read-only credentials are not present in this
local environment.

Implemented tools:

- `scripts/plan_neon_storage_recovery.py` (dry-run, read-only)
- `scripts/storage_audit.py` (read-only)
- `scripts/storage_maintenance.py` (read-only `verify`)
- `scripts/recover_neon_retention.py` (guarded recovery and reconciliation)

### What the evidence shows

- The approved deletion removed 405,980 transaction rows.
- Database size before deletion: 989,347,840 bytes.
- Database size after deletion: 989,470,720 bytes.
- Actual space reclaimed: -122,880 bytes.
- VACUUM was performed, but physical reclamation was not demonstrated.
- PostgreSQL marks deleted tuples as dead space. Ordinary VACUUM can reuse that
  space internally. It does not always return space to the operating system or
  reduce billed storage immediately.
- Neon bills storage at the branch/data level. Dead tuple reuse may reduce future
  growth, but it does not create a measured reclaim without a before/after size
  improvement.
- The large unique index
  `insider_transactions_source_accession_number_record_hash_key` remains in
  place. It protects transaction identity.

### Safe maintenance candidates

1. Ordinary autovacuum and `VACUUM (ANALYZE)`:
   - Safe and supported.
   - Reclaims dead tuples for internal reuse.
   - May not reduce physical or billed size.
   - Low locking impact.
2. `VACUUM FULL`:
   - Could reduce physical size, but rewrites the table.
   - Requires ACCESS EXCLUSIVE lock and downtime.
   - Not authorized in this programme.
3. `REINDEX`:
   - Could rebuild index bloat, but locks and writes WAL.
   - Not authorized without impact assessment.
4. `DROP INDEX` on the unique constraint:
   - Not allowed. Integrity constraint must stay.
5. Dropping a duplicate candidate index:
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

## B. Reconciliation of the 29-Record Difference

Deleted Neon rows versus R2 reconstructed counts:

| Quarter | Deleted Neon rows | R2 reconstructed count | Difference |
|---|---:|---:|---:|
| 2023-Q4 | 79,366 | 79,370 | 4 |
| 2024-Q1 | 154,281 | 154,295 | 14 |
| 2024-Q2 | 97,451 | 97,460 | 9 |
| 2024-Q3 | 74,882 | 74,884 | 2 |
| Total | 405,980 | 406,009 | 29 |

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
limited by missing credentials.

## D. Preserved Work

- Existing branch changes were preserved.
- Approved retention window was not changed.
- No further Neon records were deleted.
- Credentials, R2 archives, and integrity constraints were not altered.
- Ordinary code defects found in this pass were fixed.
- Regression tests were added.

## E. Final verification snapshot

- Working branch: `freebuff/946841c9cd36bde4956f1c4b`
- Latest commit after this update: the HEAD commit of this branch (reported in the final chat message).
- Branch push: verified with `git ls-remote origin`; remote SHA matches local
  HEAD.
- Comparison with `origin/main`: 10 commits and 30 changed files ahead of
  `origin/main` (`8784826250429043caf2fc565da3a9c108d19abb`).
- CI for the latest commit: no workflow run exists for the final commit. The
  repository's `python-tests.yml` is configured to run only on pull requests
  and pushes to `consolidated-pipeline-fixes-7101963725477938266`, so this
  branch is not covered by that workflow. The Neon recovery workflow ran
  successfully for earlier branch commits.
- Full local test suite: `1110 passed, 14 skipped` in 100.73 seconds.
- Read-only self-checks: storage plan PASS, pointer reconciliation PASS,
  R2 guard PASS.

## F. Credential wiring findings

Existing read-only secrets are already referenced by workflows:

- `DATABASE_READ_ONLY_URL`
- `R2_READ_ONLY_ACCESS_KEY_ID`
- `R2_READ_ONLY_SECRET_ACCESS_KEY`
- `R2_ENDPOINT`
- `R2_BUCKET_NAME`
- `SEC_USER_AGENT`

Existing suitable workflow:

- `.github/workflows/r2-readonly-verification.yml` verifies R2 archive
  objects, manifests, checksums, ZIP CRC, Neon provenance, and the
  archive-backed ticker universe. It uses only the read-only secrets.

Gap found and fixed:

- No workflow reported Neon storage, table, index, dead-tuple, or reusable-space
  measurements. A new workflow was added:
  `.github/workflows/neon-storage-readonly.yml`. It is `workflow_dispatch`
  only, has `contents: read`, sets `DATABASE_URL` to
  `DATABASE_READ_ONLY_URL`, runs `storage_audit.py`,
  `plan_neon_storage_recovery.py --dry-run`, and `verify_r2_readonly.py` for
  the four target quarters, and uploads reports. It was not dispatched.

## G. Exact reconciliation evidence

Production recovery report (artifact from run `53125182819`, commit
`6c4baf1f2178c5bb64195d700677ff036b8d9919`) shows:

| Quarter | Raw R2 records | Neon records inserted before deletion | Difference | Unique hashes in R2 |
|---|---:|---:|---:|---:|
| 2023-Q4 | 79,370 | 79,366 | 4 | 79,370 |
| 2024-Q1 | 154,295 | 154,281 | 14 | 154,295 |
| 2024-Q2 | 97,460 | 97,451 | 9 | 97,460 |
| 2024-Q3 | 74,884 | 74,882 | 2 | 74,884 |
| Total | 406,009 | 405,980 | 29 | 406,009 |

Interpretation:

- All unique R2 hashes equal raw record counts, so there are no duplicate
  transaction hashes inside any target archive.
- The 29 additional R2 records are the difference between parsed records and
  inserted records. They are invalid or quarantined records that were rejected
  during normalization and were never inserted into Neon.
- The recovery gate `all_target_neon_records_in_r2` passed before deletion, so
  every deleted Neon record hash was present in R2.
- Missing Neon record hashes: 0.
- Post-checks passed: target periods have zero rows, retained periods are
  intact, provenance is intact, ingestion state is intact, the unique
  constraint is present, R2 retrieval is verified, and historical access is
  verified.
- Database size before deletion: 989,347,840 bytes.
- Database size after deletion: 989,470,720 bytes.
- Actual space reclaimed: -122,880 bytes.
- VACUUM was performed, but physical reclamation was not demonstrated.

## H. Architecture grading (15 areas)

| # | Area | Grade | Evidence |
|---|---|---|---|
| 1 | SEC dataset discovery and acquisition | PASS | `data/acquisition_state.py` discovers published URLs from the SEC index; local tests cover URL validation and period handling. |
| 2 | Dataset parsing, normalization and validation | PASS | `data/sec_dataset_pipeline.py`; full suite passes. |
| 3 | R2 immutable archive and manifest verification | PASS | `scripts/verify_r2_readonly.py` self-check passes; production R2 workflow exists and uses read-only credentials. |
| 4 | Acquisition state and provenance (83 records) | PASS | Recovery report shows 83 provenance rows and 83 ingestion-state rows before and after deletion. |
| 5 | Normalized Parquet archive | PASS | Local tests and export/verification code present. |
| 6 | Neon operational storage and retention | PARTIAL | Retention gate passed; physical storage reclamation was not demonstrated. |
| 7 | Storage recovery and 29-record reconciliation | PASS | Recovery report shows 0 missing Neon hashes and 29 invalid or quarantined R2 records. |
| 8 | Research data access (Neon plus R2 fallback) | PASS | Historical access check passed for all four target quarters in the recovery run. |
| 9 | Point-in-time publication and session rules | PASS | `research/point_in_time.py` with local tests. |
| 10 | Versioned feature dataset | PASS | `features/dataset.py` with local tests. |
| 11 | Model evaluation and promotion gate | PARTIAL | Implementation and local tests exist; no real metrics or holdout results yet. |
| 12 | Decision engine | PASS | `decisions/engine.py` with local tests. |
| 13 | Paper trading simulator | PARTIAL | Implementation and local tests exist; no live broker or market execution. |
| 14 | Monitoring and recovery procedures | PASS | `monitoring/health.py` with local tests. |
| 15 | Read-only security and credential wiring | PASS | Role checks, read-only guards, self-checks, and existing read-only secrets and workflows are implemented. |

## I. Grading

### Storage recovery architecture: PARTIAL

- Deletion gate and post-checks: PASS.
- Historical reconstruction and reconciliation: PASS.
- Physical storage reclamation: NOT demonstrated.
- Safe maintenance plan: IMPLEMENTED, not production verified.

### Historical research architecture: PASS for implementation, PARTIAL for production data

- R2 retrieval and verification: PASS.
- Manifest and checksum validation: PASS.
- Normalization and validation reporting: PASS.
- Production historical data verification: Verified for the four target quarters by the recovery run; broader production verification remains limited by credentials.

## J. Commit

This follow-up adds code fixes, regression tests, a read-only storage audit workflow,
and this report. It does not merge into main.
