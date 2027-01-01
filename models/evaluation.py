"""Chronological model development, walk-forward evaluation and promotion gates.

The design is deliberately conservative:

- Splits are chronological only. No random splitting.
- Validation windows are purged by an embargo equal to the outcome horizon so
  overlapping forward-return windows never leak across train/test.
- The final chronological block is an untouched holdout and is evaluated once.
- Baselines are always reported next to any learned model.
- A model is never promoted just because it beats a weak baseline on one split.
"""

from __future__ import annotations

import datetime as _dt
import math
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Mapping, Sequence


class ModelEvaluationError(Exception):
    """Raised when model evaluation inputs are invalid."""


@dataclass(frozen=True)
class TrainingRow:
    event_id: str
    symbol: str
    event_date: str
    features: Mapping[str, float]
    forward_excess_return: float
    sector: str = ""
    regime: str = ""


@dataclass(frozen=True)
class Fold:
    index: int
    train: tuple[TrainingRow, ...]
    test: tuple[TrainingRow, ...]
    train_end_date: str
    test_start_date: str
    test_end_date: str


@dataclass(frozen=True)
class ModelArtifact:
    model_version: str
    model_kind: str
    feature_set_version: str
    feature_names: tuple[str, ...]
    coefficients: tuple[float, ...]
    intercept: float
    feature_means: tuple[float, ...]
    feature_scales: tuple[float, ...]
    training_start_date: str
    training_end_date: str
    metrics: Mapping[str, float] = field(default_factory=dict)


def _day(value: str) -> _dt.date:
    try:
        return _dt.date.fromisoformat(str(value).strip()[:10])
    except ValueError as exc:
        raise ModelEvaluationError(f"Invalid event date: {value!r}") from exc


def build_training_rows(
    snapshots: Iterable[Any],
    forward_excess_returns: Mapping[str, float],
    *,
    sectors: Mapping[str, str] | None = None,
    regimes: Mapping[str, str] | None = None,
) -> list[TrainingRow]:
    """Join feature snapshots to realized forward excess returns by event_id."""
    rows: list[TrainingRow] = []
    sector_map = sectors or {}
    regime_map = regimes or {}
    for snapshot in snapshots:
        event_id = getattr(snapshot, "event_id", None) or snapshot.get("event_id")
        if event_id not in forward_excess_returns:
            continue
        ret = float(forward_excess_returns[event_id])
        if not math.isfinite(ret):
            continue
        event_date = str(getattr(snapshot, "prediction_timestamp", None) or snapshot.get("prediction_timestamp"))[:10]
        rows.append(
            TrainingRow(
                event_id=str(event_id),
                symbol=str(getattr(snapshot, "symbol", None) or snapshot.get("symbol")),
                event_date=event_date,
                features=dict(getattr(snapshot, "values", None) or snapshot.get("values") or {}),
                forward_excess_return=ret,
                sector=str(sector_map.get(str(getattr(snapshot, "symbol", None) or snapshot.get("symbol")), "")),
                regime=str(regime_map.get(event_date, "")),
            )
        )
    rows.sort(key=lambda r: (r.event_date, r.event_id))
    return rows


def split_holdout(
    rows: Sequence[TrainingRow],
    *,
    holdout_fraction: float = 0.2,
) -> tuple[list[TrainingRow], list[TrainingRow]]:
    """Chronological development/holdout split. Holdout is the newest block."""
    ordered = sorted(rows, key=lambda r: (r.event_date, r.event_id))
    if len(ordered) < 5:
        raise ModelEvaluationError("At least five rows are required to split a holdout.")
    if not (0.05 <= holdout_fraction <= 0.5):
        raise ModelEvaluationError("holdout_fraction must be between 0.05 and 0.5.")
    cutoff_index = int(round(len(ordered) * (1.0 - holdout_fraction)))
    cutoff_index = max(1, min(len(ordered) - 1, cutoff_index))
    holdout_start = ordered[cutoff_index].event_date
    development = [r for r in ordered if r.event_date < holdout_start]
    holdout = [r for r in ordered if r.event_date >= holdout_start]
    if not development or not holdout:
        raise ModelEvaluationError("Holdout split produced an empty block.")
    return development, holdout


def walk_forward_folds(
    rows: Sequence[TrainingRow],
    *,
    n_folds: int = 3,
    embargo_days: int = 30,
) -> list[Fold]:
    """Expanding-window chronological folds with a purge/embargo gap."""
    ordered = sorted(rows, key=lambda r: (r.event_date, r.event_id))
    if n_folds < 2:
        raise ModelEvaluationError("n_folds must be at least 2.")
    if embargo_days < 0:
        raise ModelEvaluationError("embargo_days cannot be negative.")
    if len(ordered) < n_folds * 2:
        raise ModelEvaluationError("Not enough rows for the requested fold count.")

    unique_dates = sorted({r.event_date for r in ordered})
    if len(unique_dates) < n_folds + 1:
        raise ModelEvaluationError("Not enough distinct dates for chronological folds.")

    # Divide the data into n_folds + 1 roughly equal contiguous blocks so that
    # no evaluation fold is disproportionately large (the final fold in the old
    # scheme absorbed all remaining rows).
    total = len(ordered)
    chunk = total // (n_folds + 1)
    remainder = total % (n_folds + 1)
    boundaries: list[int] = [0]
    position = 0
    for index in range(n_folds + 1):
        size = chunk + (1 if index < remainder else 0)
        position += size
        boundaries.append(position)
    folds: list[Fold] = []
    for fold_index in range(n_folds):
        test_start = boundaries[fold_index + 1]
        test_end = boundaries[fold_index + 2]
        test_rows = ordered[test_start:test_end]
        if not test_rows:
            continue
        test_start_date = test_rows[0].event_date
        test_end_date = test_rows[-1].event_date
        purge_before = (
            _day(test_start_date) - _dt.timedelta(days=embargo_days)
        ).isoformat()
        train_rows = [r for r in ordered[:test_start] if r.event_date <= purge_before]
        if not train_rows:
            raise ModelEvaluationError(f"Fold {fold_index} has an empty training set after embargo.")
        folds.append(
            Fold(
                index=fold_index,
                train=tuple(train_rows),
                test=tuple(test_rows),
                train_end_date=train_rows[-1].event_date,
                test_start_date=test_start_date,
                test_end_date=test_end_date,
            )
        )
    if not folds:
        raise ModelEvaluationError("No valid walk-forward folds were produced.")
    return folds


class NoSignalModel:
    """Predicts the training base rate for every row."""

    model_kind = "no_signal_baseline"

    def __init__(self) -> None:
        self.base_rate = 0.5

    def fit(self, rows: Sequence[TrainingRow], feature_names: Sequence[str]) -> "NoSignalModel":
        labels = [1.0 if r.forward_excess_return > 0 else 0.0 for r in rows]
        self.base_rate = (sum(labels) / len(labels)) if labels else 0.5
        return self

    def predict_proba(self, rows: Sequence[TrainingRow]) -> list[float]:
        return [self.base_rate for _ in rows]


class InsiderHeuristicModel:
    """Simple rule: probability rises with discretionary buying pressure."""

    model_kind = "insider_heuristic_baseline"

    def __init__(self) -> None:
        self.base_rate = 0.5

    def _score(self, row: TrainingRow) -> float:
        ratio = float(row.features.get("buy_value_ratio_90d", 0.0) or 0.0)
        clustered = float(row.features.get("clustered_buying", 0.0) or 0.0)
        return max(0.0, min(1.0, ratio)) * 0.6 + (0.4 if clustered >= 1.0 else 0.0)

    def fit(self, rows: Sequence[TrainingRow], feature_names: Sequence[str]) -> "InsiderHeuristicModel":
        labels = [1.0 if r.forward_excess_return > 0 else 0.0 for r in rows]
        self.base_rate = (sum(labels) / len(labels)) if labels else 0.5
        return self

    def predict_proba(self, rows: Sequence[TrainingRow]) -> list[float]:
        result: list[float] = []
        for row in rows:
            score = self._score(row)
            prob = self.base_rate + (score - 0.5) * 0.2
            result.append(max(0.01, min(0.99, prob)))
        return result


class LogisticModel:
    """Deterministic logistic regression with train-only standardization."""

    model_kind = "logistic_regression"

    def __init__(
        self,
        *,
        l2: float = 0.01,
        learning_rate: float = 0.1,
        epochs: int = 400,
    ) -> None:
        self.l2 = float(l2)
        self.learning_rate = float(learning_rate)
        self.epochs = int(epochs)
        self.feature_names: tuple[str, ...] = ()
        self.means: list[float] = []
        self.scales: list[float] = []
        self.weights: list[float] = []
        self.intercept = 0.0

    @staticmethod
    def _sigmoid(z: float) -> float:
        if z >= 0:
            ez = math.exp(-z)
            return 1.0 / (1.0 + ez)
        ez = math.exp(z)
        return ez / (1.0 + ez)

    def _vector(self, row: TrainingRow) -> list[float]:
        return [float(row.features.get(name, 0.0) or 0.0) for name in self.feature_names]

    def fit(self, rows: Sequence[TrainingRow], feature_names: Sequence[str]) -> "LogisticModel":
        if not rows:
            raise ModelEvaluationError("Cannot train on an empty dataset.")
        self.feature_names = tuple(feature_names)
        n = len(rows)
        d = len(self.feature_names)
        vectors = [self._vector(r) for r in rows]
        self.means = [sum(v[j] for v in vectors) / n for j in range(d)]
        self.scales = []
        for j in range(d):
            var = sum((v[j] - self.means[j]) ** 2 for v in vectors) / n
            self.scales.append(math.sqrt(var) if var > 0 else 1.0)

        normalized = [
            [(v[j] - self.means[j]) / self.scales[j] for j in range(d)]
            for v in vectors
        ]
        labels = [1.0 if r.forward_excess_return > 0 else 0.0 for r in rows]
        weights = [0.0] * d
        intercept = math.log(max(1e-6, sum(labels) / max(1e-6, n - sum(labels))))

        for _ in range(self.epochs):
            grad_w = [0.0] * d
            grad_b = 0.0
            for x, y in zip(normalized, labels):
                z = intercept + sum(w * xi for w, xi in zip(weights, x))
                p = self._sigmoid(z)
                err = p - y
                grad_b += err
                for j in range(d):
                    grad_w[j] += err * x[j]
            for j in range(d):
                weights[j] -= self.learning_rate * (grad_w[j] / n + self.l2 * weights[j])
            intercept -= self.learning_rate * (grad_b / n)

        self.weights = weights
        self.intercept = intercept
        return self

    def predict_proba(self, rows: Sequence[TrainingRow]) -> list[float]:
        result: list[float] = []
        for row in rows:
            v = self._vector(row)
            z = self.intercept
            for j, w in enumerate(self.weights):
                z += w * ((v[j] - self.means[j]) / self.scales[j])
            result.append(self._sigmoid(z))
        return result

    def to_artifact(
        self,
        *,
        model_version: str,
        feature_set_version: str,
        train_rows: Sequence[TrainingRow],
        metrics: Mapping[str, float],
    ) -> ModelArtifact:
        return ModelArtifact(
            model_version=model_version,
            model_kind=self.model_kind,
            feature_set_version=feature_set_version,
            feature_names=self.feature_names,
            coefficients=tuple(self.weights),
            intercept=float(self.intercept),
            feature_means=tuple(self.means),
            feature_scales=tuple(self.scales),
            training_start_date=min(r.event_date for r in train_rows),
            training_end_date=max(r.event_date for r in train_rows),
            metrics=dict(metrics),
        )


def _safe_log(p: float) -> float:
    return math.log(max(1e-15, min(1.0 - 1e-15, p)))


def roc_auc(labels: Sequence[int], probs: Sequence[float]) -> float | None:
    positives = [(p, i) for i, (y, p) in enumerate(zip(labels, probs)) if y == 1]
    negatives = [(p, i) for i, (y, p) in enumerate(zip(labels, probs)) if y == 0]
    if not positives or not negatives:
        return None
    favorable = 0.0
    for p_pos, i_pos in positives:
        for p_neg, i_neg in negatives:
            if p_pos > p_neg:
                favorable += 1.0
            elif p_pos == p_neg and i_pos > i_neg:
                favorable += 0.5
    return favorable / (len(positives) * len(negatives))


def evaluate_predictions(
    rows: Sequence[TrainingRow],
    probabilities: Sequence[float],
    *,
    threshold: float = 0.5,
    bins: int = 5,
) -> dict[str, Any]:
    """Probabilistic scoring, calibration and ranking metrics."""
    if len(rows) != len(probabilities):
        raise ModelEvaluationError("rows and probabilities must have equal length.")
    n = len(rows)
    if n == 0:
        return {
            "sample_size": 0,
            "event_rate": None,
            "brier_score": None,
            "log_loss": None,
            "roc_auc": None,
            "precision": None,
            "recall": None,
            "top_decile_mean_excess_return": None,
            "bottom_decile_mean_excess_return": None,
            "top_decile_lift": None,
            "turnover_proxy": None,
            "top_decile_max_drawdown": None,
            "calibration": [],
        }
    labels = [1 if r.forward_excess_return > 0 else 0 for r in rows]
    probs = [max(1e-9, min(1.0 - 1e-9, float(p))) for p in probabilities]
    event_rate = sum(labels) / n
    brier = sum((p - y) ** 2 for p, y in zip(probs, labels)) / n
    log_loss = -sum(
        y * _safe_log(p) + (1 - y) * _safe_log(1 - p)
        for y, p in zip(labels, probs)
    ) / n
    auc = roc_auc(labels, probs)

    predicted_positive = [p >= threshold for p in probs]
    tp = sum(1 for y, pp in zip(labels, predicted_positive) if y == 1 and pp)
    fp = sum(1 for y, pp in zip(labels, predicted_positive) if y == 0 and pp)
    fn = sum(1 for y, pp in zip(labels, predicted_positive) if y == 1 and not pp)
    precision = (tp / (tp + fp)) if (tp + fp) else None
    recall = (tp / (tp + fn)) if (tp + fn) else None

    ranked = sorted(
        zip(probs, rows),
        key=lambda item: (-item[0], item[1].event_date, item[1].event_id),
    )
    decile_n = max(1, n // 10)
    top = ranked[:decile_n]
    bottom = ranked[-decile_n:]
    top_mean = sum(r.forward_excess_return for _, r in top) / len(top)
    bottom_mean = sum(r.forward_excess_return for _, r in bottom) / len(bottom)
    top_lift = (top_mean - event_rate) if event_rate is not None else None
    # Turnover proxy: fraction of top-decile names changing across predictions
    # when ordered chronologically (equal-weight rebalance at each event).
    chronological = sorted(
        zip(probs, rows),
        key=lambda item: (item[1].event_date, item[1].event_id),
    )
    top_set = {r.event_id for _, r in ranked[:decile_n]}
    selected_in_time = [1.0 if r.event_id in top_set else 0.0 for _, r in chronological]
    turnover = None
    if len(selected_in_time) >= 2:
        changes = sum(
            1 for i in range(1, len(selected_in_time))
            if selected_in_time[i] != selected_in_time[i - 1]
        )
        turnover = changes / (len(selected_in_time) - 1)

    # Equal-weight sequential top-decile return and drawdown.
    equity = 1.0
    peak = 1.0
    max_dd = 0.0
    for _, r in top:
        equity *= (1.0 + r.forward_excess_return)
        peak = max(peak, equity)
        if peak > 0:
            max_dd = max(max_dd, (peak - equity) / peak)

    calibration: list[dict[str, Any]] = []
    for bin_index in range(bins):
        low = bin_index / bins
        high = (bin_index + 1) / bins
        members = [
            (p, y)
            for p, y in zip(probs, labels)
            if (low <= p < high) or (bin_index == bins - 1 and p == high)
        ]
        if not members:
            continue
        calibration.append(
            {
                "bin_low": round(low, 4),
                "bin_high": round(high, 4),
                "count": len(members),
                "mean_predicted": round(sum(p for p, _ in members) / len(members), 6),
                "observed_rate": round(sum(y for _, y in members) / len(members), 6),
            }
        )

    return {
        "sample_size": n,
        "event_rate": round(event_rate, 6),
        "brier_score": round(brier, 6),
        "log_loss": round(log_loss, 6),
        "roc_auc": round(auc, 6) if auc is not None else None,
        "precision": round(precision, 6) if precision is not None else None,
        "recall": round(recall, 6) if recall is not None else None,
        "top_decile_mean_excess_return": round(top_mean, 6),
        "bottom_decile_mean_excess_return": round(bottom_mean, 6),
        "top_decile_lift": round(top_lift, 6) if top_lift is not None else None,
        "turnover_proxy": round(turnover, 6) if turnover is not None else None,
        "top_decile_max_drawdown": round(max_dd, 6),
        "calibration": calibration,
    }


def evaluate_model_on_rows(
    model: Any,
    rows: Sequence[TrainingRow],
    *,
    threshold: float = 0.5,
) -> dict[str, Any]:
    probs = model.predict_proba(rows)
    return evaluate_predictions(rows, probs, threshold=threshold)


def evaluate_walk_forward(
    rows: Sequence[TrainingRow],
    *,
    feature_names: Sequence[str],
    model_factory: Callable[[], Any] = LogisticModel,
    n_folds: int = 3,
    embargo_days: int = 30,
    include_baselines: bool = True,
) -> dict[str, Any]:
    """Run walk-forward evaluation and return per-fold, aggregate and baseline results."""
    folds = walk_forward_folds(rows, n_folds=n_folds, embargo_days=embargo_days)
    fold_results: list[dict[str, Any]] = []
    all_probs: list[float] = []
    all_rows: list[TrainingRow] = []
    baseline_probs: dict[str, list[float]] = {}

    for fold in folds:
        model = model_factory()
        model.fit(fold.train, feature_names)
        probs = model.predict_proba(fold.test)
        metrics = evaluate_predictions(fold.test, probs)
        fold_results.append(
            {
                "fold": fold.index,
                "train_size": len(fold.train),
                "test_size": len(fold.test),
                "train_end_date": fold.train_end_date,
                "test_start_date": fold.test_start_date,
                "test_end_date": fold.test_end_date,
                "metrics": metrics,
            }
        )
        all_probs.extend(probs)
        all_rows.extend(fold.test)

        if include_baselines:
            for name, baseline in (
                ("no_signal", NoSignalModel()),
                ("insider_heuristic", InsiderHeuristicModel()),
            ):
                baseline.fit(fold.train, feature_names)
                baseline_probs.setdefault(name, []).extend(baseline.predict_proba(fold.test))

    aggregate = evaluate_predictions(all_rows, all_probs)
    aggregate["metric_scope"] = "pooled_fold_metrics (not an independent holdout)"
    baselines: dict[str, Any] = {}
    if include_baselines:
        for name, probs in baseline_probs.items():
            baselines[name] = evaluate_predictions(all_rows, probs)

    return {
        "folds": fold_results,
        "aggregate": aggregate,
        "aggregate_type": "pooled_fold_metrics",
        "baselines": baselines,
        "baseline_market_benchmark_excess_return": 0.0,
        "settings": {"n_folds": n_folds, "embargo_days": embargo_days},
    }


def promotion_decision(
    *,
    candidate: Mapping[str, Any],
    baselines: Mapping[str, Mapping[str, Any]],
    min_sample_size: int = 200,
    min_auc: float = 0.55,
    min_top_decile_excess_return: float = 0.0,
) -> dict[str, Any]:
    """Promote only with independent evidence across multiple criteria."""
    reasons: list[str] = []
    if int(candidate.get("sample_size") or 0) < min_sample_size:
        reasons.append(f"sample_size below {min_sample_size}")
    auc = candidate.get("roc_auc")
    if auc is None or float(auc) < min_auc:
        reasons.append(f"roc_auc below {min_auc}")
    top = candidate.get("top_decile_mean_excess_return")
    if top is None or float(top) <= min_top_decile_excess_return:
        reasons.append("top-decile excess return is not positive")
    brier = candidate.get("brier_score")
    log_loss = candidate.get("log_loss")
    for name, base in baselines.items():
        base_brier = base.get("brier_score")
        base_ll = base.get("log_loss")
        if brier is not None and base_brier is not None and float(brier) >= float(base_brier):
            reasons.append(f"brier_score does not improve on baseline {name}")
        if log_loss is not None and base_ll is not None and float(log_loss) >= float(base_ll):
            reasons.append(f"log_loss does not improve on baseline {name}")
        base_top = base.get("top_decile_mean_excess_return")
        if top is not None and base_top is not None and float(top) <= float(base_top):
            reasons.append(f"top-decile excess return does not beat baseline {name}")
    # Calibration check: every non-empty bin must be evaluated. Empty and small
    # bins are handled safely (skipped), but a single acceptable bin cannot
    # imply the whole model is calibrated.
    calibration = candidate.get("calibration") or []
    if calibration:
        unreliable_bins = 0
        checked_bins = 0
        for entry in calibration:
            count = int(entry.get("count") or 0)
            if count < 5:
                # Small bins are not reliable calibration evidence.
                unreliable_bins += 1
                continue
            mean_predicted = entry.get("mean_predicted")
            observed_rate = entry.get("observed_rate")
            if mean_predicted is None or observed_rate is None:
                unreliable_bins += 1
                continue
            checked_bins += 1
            if float(mean_predicted) > float(observed_rate) + 0.25:
                reasons.append(
                    f"calibration is materially over-confident in bin "
                    f"{entry.get('bin_low')}-{entry.get('bin_high')}"
                )
            if float(mean_predicted) < float(observed_rate) - 0.25:
                reasons.append(
                    f"calibration is materially under-confident in bin "
                    f"{entry.get('bin_low')}-{entry.get('bin_high')}"
                )
        # Reject if no bin provided reliable calibration evidence.
        if checked_bins == 0 and len(calibration) > 0:
            reasons.append("calibration evidence is unreliable (no sufficiently populated bins)")
        # Reject if the majority of bins are unreliable.
        if unreliable_bins > len(calibration) // 2 and len(calibration) > 1:
            reasons.append("calibration relies on too many small or empty bins")
    return {
        "promoted": not reasons,
        "decision": "PROMOTE" if not reasons else "ABSTAIN",
        "reasons": reasons,
    }
