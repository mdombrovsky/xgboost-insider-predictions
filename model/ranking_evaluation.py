"""Evaluate daily company rankings from holdout predictions and returns."""

from dataclasses import dataclass

import numpy as np
import pandas as pd
from scipy.stats import spearmanr

_BUCKET_COUNT = 10
_SPREAD_WEIGHTS = 0.5 ** np.arange(_BUCKET_COUNT // 2)
_INDICATORS = ("decile_spread", "weighted_spread", "bucket_spearman", "company_spearman")
_DECILES = tuple(f"d{number}" for number in range(1, _BUCKET_COUNT + 1))
_STATISTICS = ("mean", "std")
_PERCENT_SCALE = 100


@dataclass(frozen=True)
class RankingEvaluation:
    """Daily indicators, summaries, and coverage. Returns and spreads are in decimal units."""

    daily: pd.DataFrame
    summary: pd.DataFrame
    decile_summary: pd.DataFrame
    market_return_mean: float
    excluded_dates: int
    excluded_observations: int

    def report_row(self) -> dict[str, int | float]:
        """Flatten aggregates and coverage for CSV, with spreads in percentage points."""
        row = {}
        for indicator in _INDICATORS:
            multiplier, unit = (_PERCENT_SCALE, "_pp") if indicator.endswith("_spread") else (1, "")
            for statistic in _STATISTICS:
                row[f"{indicator}_{statistic}{unit}"] = float(self.summary.at[indicator, statistic] * multiplier)
            row[f"{indicator}_valid_days"] = int(self.summary.at[indicator, "valid_days"])

        companies = self.daily["company_count"]
        return {
            **row,
            "evaluated_dates": len(companies),
            "excluded_dates": self.excluded_dates,
            "evaluated_company_days": int(companies.sum()),
            "mean_companies_per_date": float(companies.mean()),
            "missing_or_non_finite_company_days": self.excluded_observations,
        }

    def decile_report_row(self) -> dict[str, float]:
        """Report raw decile statistics and the mean CRSP benchmark in percent."""
        return {
            "market_return_mean_pct": self.market_return_mean * _PERCENT_SCALE,
            **{
                f"{decile}_raw_{statistic}_pct": float(self.decile_summary.at[decile, statistic] * _PERCENT_SCALE)
                for decile in _DECILES
                for statistic in _STATISTICS
            },
        }


def _spearman(left: np.ndarray, right: np.ndarray) -> float:
    if np.all(left == left[0]) or np.all(right == right[0]):
        return np.nan
    return spearmanr(left, right).statistic


def _decile_returns(returns: np.ndarray) -> np.ndarray:
    buckets = np.array_split(returns, _BUCKET_COUNT)
    # Preserve exact ties when buckets of different sizes contain the same constant return.
    return np.array([bucket[0] if np.all(bucket == bucket[0]) else bucket.mean() for bucket in buckets])


def _evaluate_day(adjusted: np.ndarray, predicted: np.ndarray) -> tuple[float, float, float, float]:
    bucket_returns = _decile_returns(adjusted)
    pairs = len(_SPREAD_WEIGHTS)
    spreads = bucket_returns[::-1][:pairs] - bucket_returns[:pairs]
    return (
        spreads[0],
        np.average(spreads, weights=_SPREAD_WEIGHTS),
        _spearman(np.arange(_BUCKET_COUNT), bucket_returns),
        _spearman(predicted, adjusted),
    )


def evaluate_ranking(observations: pd.DataFrame) -> RankingEvaluation:
    """Rank finite predictions by date, breaking prediction ties by CIK.

    Include the full holdout in ``observations`` with columns ``date``, ``cik``,
    ``predicted``, ``adjusted_return``, and ``raw_return`` to count dates with no usable observations.
    """
    keys = ["date", "cik"]
    if observations[keys].isna().to_numpy().any():
        raise ValueError("Ranking evaluation requires a date and CIK for each observation")

    return_columns = ["predicted", "adjusted_return", "raw_return"]
    returns = observations[return_columns].to_numpy(dtype=float, na_value=np.nan)
    eligible = observations.loc[np.isfinite(returns).all(axis=1)]
    if eligible.duplicated(keys).any():
        raise ValueError("Duplicate (date, cik) in ranking evaluation rows")

    ranked = eligible.sort_values(["date", "predicted", "cik"])
    rows = []
    for date, group in ranked.groupby("date", sort=False, observed=True):
        if len(group) < _BUCKET_COUNT:
            continue
        predicted, adjusted, raw = group[return_columns].to_numpy(dtype=float).T
        # The benchmark is common to the date. Averaging the differences smooths numeric rounding.
        market_return = (raw - adjusted).mean()
        rows.append((date, len(group), *_evaluate_day(adjusted, predicted), *_decile_returns(raw), market_return))

    columns = ["date", "company_count", *_INDICATORS, *_DECILES, "market_return"]
    daily = pd.DataFrame(rows, columns=columns).set_index("date")
    values = daily.drop(columns="company_count").astype(float)
    summary = pd.DataFrame({"mean": values.mean(), "std": values.std(ddof=1), "valid_days": values.count()})
    return RankingEvaluation(
        daily=daily[["company_count", *_INDICATORS]],
        summary=summary.loc[list(_INDICATORS)],
        decile_summary=summary.loc[list(_DECILES), list(_STATISTICS)],
        market_return_mean=float(summary.at["market_return", "mean"]),
        excluded_dates=observations["date"].nunique() - len(daily),
        excluded_observations=len(observations) - len(eligible),
    )
