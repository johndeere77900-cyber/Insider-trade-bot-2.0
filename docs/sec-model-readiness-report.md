# SEC Model Readiness Evidence Report (Phase 10)

Status: **NOT yet ready for production activation.** This report records only
evidence that exists. Items marked BLOCKED need production access or separate
owner approval.

## 1. Current reference

- Working branch: `freebuff/946841c9cd36bde4956f1c4b`
- Starting merge commit: `8784826250429043caf2fc565da3a9c108d19abb`
- Head merged in PR #43: `0819d89372da9c53bbd9b8e0ec007c7a195420f5`
- `origin/main` fetched before work. No PR was merged, no workflow dispatched.

## 2. Implemented architecture

See `docs/architecture-audit-phase0.md` for the full pipeline map.

New components added in this step:

- `scripts/plan_neon_storage_recovery.py` — read-only Neon measurement and
  staged recovery plan (Stage A/B/C/D) with exact SQL for review. Never mutates.
- `scripts/populate_archive_pointers.py` — guarded pointer population.
  Dry-run default. Execute requires exact token, write connection guard, single
  UPDATE shape with NULL guards, one transaction, rollback on failure.
- `.github/workflows/archive-pointer-population.yml` — manual workflow, dry-run
  default, actions pinned to commit SHAs.
- `research/point_in_time.py` — SEC acceptance timestamp, trading session,
  next tradable session, point-in-time price series, ticker resolution and
  coverage assessment.
- `features/dataset.py` — versioned feature definitions with meaning, source,
  availability rule, missing policy, deterministic snapshot hash.
- `models/evaluation.py` — chronological holdout, walk-forward folds with
  embargo, baselines, probabilistic/calibration/ranking metrics, promotion gate.
- `decisions/engine.py` — BUY / SELL / HOLD / NO TRADE with full audit fields
  and explicit rejection reasons.
- `trading/paper_simulator.py` — broker-free simulated execution, cash and
  position ledger, fees/slippage, P&L, drawdown, duplicate protection,
  restart recovery and reconciliation.
- `monitoring/health.py` — health checks, structured alerts, recovery
  procedures.

## 3. Tests run in this environment

- Full test suite before changes: 1044 passed, 14 skipped (PostgreSQL-only tests).
- New tests: `tests/test_pointer_population_and_storage_plan.py`,
  `tests/test_point_in_time_and_features.py`,
  `tests/test_models_decisions_paper_monitoring.py` — all passed.

CI passing is not proof of production data correctness.

## 4. Data coverage and integrity

- SEC archive pointer reconciliation implementation: existing read-only tool
  preserved and reused.
- Guarded pointer population: implemented and tested on local fixtures only.
  BLOCKED: production dry-run and approved execution not run (no production
  credentials / approval in this environment).
- Historical normalization failures: BLOCKED. The archived production ZIPs are
  not available here, so each failure could not be reproduced against the
  exact SEC source records. No validation rule was weakened.

## 5. Neon before/after measurements

BLOCKED. The read-only measurement tool is implemented and tested. No
production measurement was taken in this environment, and no production
mutation was proposed or executed. Exact SQL for review is produced by
`scripts/plan_neon_storage_recovery.py`.

## 6. R2 inventory and normalized coverage

Existing R2 archive and retention arrangement untouched. New code performs no
R2 write, overwrite, delete or lifecycle change. BLOCKED: production inventory
not re-measured here.

## 7. Model evaluation results

BLOCKED for real data. The evaluation harness is implemented and tested on
synthetic data only. No real metric, calibration or holdout result is claimed.

## 8. Backtest results and limitations

Existing backtesting engine preserved. The decision engine can abstain with
NO TRADE. BLOCKED: no real-data backtest was run.

## 9. Paper-trading results

Simulator works on local tests only (fills, fees, slippage, P&L, drawdown,
restart recovery, duplicate protection, reconciliation). No paper-trading run
against real data exists yet.

## 10. Remaining blockers

1. Reproduce and resolve Phase 1 normalization failures using archived SEC
   ZIPs. Requires read-only access to the R2 archive.
2. Run Phase 2 read-only Neon storage audit and review the staged plan.
   Requires `DATABASE_READ_ONLY_URL`.
3. Run Phase 3 pointer reconciliation dry-run, then request owner approval for
   pointer population.
4. Build verified historical market data and corporate-action dataset from FMP.
   Requires API key and acquisition runs.
5. Build real research dataset, run walk-forward evaluation and untouched
   holdout, then backtest and paper trading.

## 11. Production actions that still require owner approval

- Any Neon INSERT, UPDATE, DELETE, DDL, migration or index change, including
  the guarded archive-pointer UPDATE.
- Any R2 write, overwrite, delete or lifecycle change.
- Any workflow dispatch that accesses production Neon or R2, including
  `archive-pointer-population.yml` with `mode=EXECUTE`.
- Secret, credential, IAM or permission changes.
- Deployment or broker integration (broker work is out of scope for this
  programme).
