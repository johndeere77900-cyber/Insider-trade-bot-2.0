# SEC Platform Architecture Audit (Phase 0, read-only)

Starting reference: merge commit `8784826250429043caf2fc565da3a9c108d19abb`
(PR #43, head `0819d89372da9c53bbd9b8e0ec007c7a195420f5`). The working branch is
`freebuff/946841c9cd36bde4956f1c4b`. `origin/main` was fetched before work.

## End-to-end architecture map

```
SEC bulk dataset ZIP / filing index
  -> data/sec_dataset_pipeline.py        parse TSV, normalize, validate (fail closed)
  -> archive/s3.py + archive/interface.py R2 immutable source archive + manifest
  -> data/acquisition_state.py            ingestion_state + dataset_period provenance
  -> archive/normalized.py                deterministic Parquet normalized archive
  -> data/sec_historical_orchestrator.py  filing-level Form 3/4/5 retrieval
  -> storage/repository.py                Neon operational store (retention window)
  -> research/research_data_access.py     Neon-first, verified-R2 fallback
  -> research/insider_adapter.py          event inputs (post-filing entry only)
  -> research/price_adjustment.py         point-in-time price adjustment
  -> research/point_in_time.py            (new) publication/session/PIT rules
  -> features/dataset.py                  (new) versioned feature snapshots
  -> models/evaluation.py                 (new) chronological walk-forward evaluation
  -> decisions/engine.py                  (new) BUY/SELL/HOLD/NO TRADE decision engine
  -> trading/paper_simulator.py           (new) broker-free simulated execution
  -> monitoring/health.py                 (new) health checks and recovery procedures
```

## Components verified as already working (preserved)

- Official SEC bulk dataset download with published-URL fail-closed behaviour,
  bounded retries, ZIP CRC and manifest validation.
- R2 immutable archive interface, 7-year retention arrangement, read-only
  archive/database guards in `scripts/verify_r2_readonly.py`.
- Normalized Parquet archive export and verification.
- Lean Neon operational retention (`SEC_OPERATIONAL_RETENTION_YEARS`,
  `SEC_STORE_RAW_PAYLOAD=false`), duplicate-index migration and provenance
  maintenance tools.
- Read-only archive pointer reconciliation (`scripts/reconcile_archive_pointers.py`).
- FMP market data and corporate-action providers.
- Event-study adapter with strict post-filing entry price rule.
- Legacy feature, signal, backtest, risk and paper modules with existing tests.

## Duplicate or competing paths found

- Two feature modules: `features/engine.py` (simple legacy features) and the new
  `features/dataset.py` (versioned, documented features). The legacy module is
  preserved for existing tests; new research uses the versioned dataset module.
- Two paper-trading engines: `trading/paper.py`/`paper_engine.py` (legacy) and
  `trading/paper_simulator.py` (decision-record driven, stateful). The new
  simulator is designed for the model decision path.
- `research/event_study.py` (compatibility wrapper) and
  `research/research/event_study.py` (implementation). Wrapper retained.

## Gaps found and implemented in this programme step

| Phase | Gap | Implemented |
|---|---|---|
| 2 | No staged Neon storage recovery plan with exact SQL and estimates | `scripts/plan_neon_storage_recovery.py` (read-only, dry-run) |
| 3 | Reconciliation was read-only; no guarded pointer population | `scripts/populate_archive_pointers.py` + manual workflow, dry-run default |
| 4 | No explicit publication/session/ticker point-in-time boundary | `research/point_in_time.py` |
| 5 | No versioned, documented point-in-time feature dataset | `features/dataset.py` |
| 6 | No chronological walk-forward evaluation, baselines or promotion gate | `models/evaluation.py` |
| 7 | No explicit NO TRADE decision engine with full audit fields | `decisions/engine.py` |
| 8 | Paper trading lacked ledger, fees/slippage, P&L, restart recovery | `trading/paper_simulator.py` |
| 9 | No operational health checks or recovery procedures | `monitoring/health.py` |

## Data-integrity risks and blockers (unchanged, require production access)

- Historical normalization failures (73 rejected periods, 741 validation issue
  occurrences in the prior diagnostic) have not been re-run against archived
  production source data in this environment. The diagnostic tool
  `scripts/diagnose_sec_date_validation.py` exists; no validation rule was
  weakened.
- Production Neon measurements and pointer population are not executed here:
  no production credentials or approval are available in this environment.
- Real model metrics and holdout results cannot be computed until verified
  normalized datasets and market data are available. No metric is claimed.
- No broker, Forex or Crypto work was started.
