"""Column definitions for the insider-purchase company-day dataset."""

from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import date
from typing import Literal

import pyarrow as pa

from crsp.features.buyer_history import BUYER_HISTORY_METADATA, buyer_history_columns, purchase_cluster_windows
from features.config import MAX_DATA_LOOKBACK_DAYS

PURCHASE_FILING_RECENCY_COLUMN = "days_since_latest_purchase_filing"
SEC_COVERAGE_START_DATE = date(2006, 1, 1)


_IDENTIFIER_FIELDS = (
    pa.field("cik", pa.int64(), nullable=False),
    pa.field("permco", pa.int32(), nullable=False),
    pa.field("permno", pa.int32(), nullable=False),
    pa.field("date", pa.date32(), nullable=False),
)


@dataclass(frozen=True)
class _WindowedFeature:
    prefix: str
    arrow_type: pa.DataType
    grain: Literal["transaction", "owner", "filing"]
    aggregate_sql: str
    zero_when_empty: bool = False
    date_basis: Literal["filing_date", "transaction_date"] = "filing_date"


PURCHASE_OWNER_ROLES = ("officer", "director", "ten_percent_owner", "other")
_DISTINCT_OWNER_COUNT = "COUNT(DISTINCT purchase.owner_cik)"
_WINDOWED_OWNER_COUNT = f"{_DISTINCT_OWNER_COUNT} FILTER (WHERE {{window}})"
_FILING_DELAY_DAYS = "purchase.filing_date - purchase.purchase_date"
_FILING_DELAY_FILTER = "FILTER (WHERE {window} AND purchase.purchase_date <= purchase.filing_date)"

# Feature order here determines the exported column order.
_WINDOWED_FEATURES = (
    _WindowedFeature(
        prefix="purchase_transaction_count",
        arrow_type=pa.int32(),
        grain="transaction",
        aggregate_sql="COUNT(purchase.transaction_id) FILTER (WHERE {window})::integer",
        zero_when_empty=True,
    ),
    _WindowedFeature(
        prefix="purchase_value",
        arrow_type=pa.float64(),
        grain="transaction",
        aggregate_sql="COALESCE(SUM(purchase.transaction_value) FILTER (WHERE {window}), 0)::double precision",
        zero_when_empty=True,
    ),
    _WindowedFeature(
        prefix="mean_purchase_to_prior_holdings_ratio",
        arrow_type=pa.float64(),
        grain="transaction",
        aggregate_sql="AVG(purchase.purchase_to_prior_holdings_ratio) FILTER (WHERE {window})",
    ),
    _WindowedFeature(
        prefix="median_purchase_to_prior_holdings_ratio",
        arrow_type=pa.float64(),
        grain="transaction",
        aggregate_sql=(
            "PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY purchase.purchase_to_prior_holdings_ratio)"
            " FILTER (WHERE {window})"
        ),
    ),
    _WindowedFeature(
        prefix="position_establishing_purchase_share",
        arrow_type=pa.float64(),
        grain="transaction",
        aggregate_sql="(AVG(purchase.establishes_reported_position) FILTER (WHERE {window}))::double precision",
    ),
    _WindowedFeature(
        prefix="insider_purchase_count",
        arrow_type=pa.int32(),
        grain="owner",
        aggregate_sql=f"{_WINDOWED_OWNER_COUNT}::integer",
        zero_when_empty=True,
    ),
    *(
        _WindowedFeature(
            prefix=f"insider_purchase_{role}_pct",
            arrow_type=pa.float64(),
            grain="owner",
            aggregate_sql=(
                f"100.0::double precision * ({_DISTINCT_OWNER_COUNT} "
                f"FILTER (WHERE {{window}} AND purchase.is_owner_{role}))"
                f" / NULLIF({_WINDOWED_OWNER_COUNT}, 0)"
            ),
        )
        for role in PURCHASE_OWNER_ROLES
    ),
    _WindowedFeature(
        prefix="form4_filing_count",
        arrow_type=pa.int32(),
        grain="filing",
        aggregate_sql="COUNT(DISTINCT purchase.filing_id) FILTER (WHERE {window})::integer",
        zero_when_empty=True,
    ),
    _WindowedFeature(
        prefix="mean_purchase_to_filing_delay_days",
        arrow_type=pa.float64(),
        grain="transaction",
        aggregate_sql=f"(AVG({_FILING_DELAY_DAYS}) {_FILING_DELAY_FILTER})::double precision",
    ),
    _WindowedFeature(
        prefix="median_purchase_to_filing_delay_days",
        arrow_type=pa.float64(),
        grain="transaction",
        aggregate_sql=f"PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY {_FILING_DELAY_DAYS}) {_FILING_DELAY_FILTER}",
    ),
    _WindowedFeature(
        prefix="joint_filing_purchase_value_share",
        arrow_type=pa.float64(),
        grain="transaction",
        aggregate_sql=(
            "(COALESCE(SUM(purchase.positive_purchase_value) FILTER (WHERE {window} AND purchase.owner_count > 1), 0)"
            " / NULLIF(SUM(purchase.positive_purchase_value) FILTER (WHERE {window}), 0))::double precision"
        ),
        date_basis="transaction_date",
    ),
)


def purchase_history_coverage_column(days: int) -> str:
    return f"purchase_history_complete_{days}d"


def windowed_purchase_features(
    lookback_days: Sequence[int],
) -> Iterator[tuple[_WindowedFeature, int, str | None, str]]:
    """Yield each windowed specification and the column name it produces."""
    for feature in _WINDOWED_FEATURES:
        date_basis = None if feature.grain == "filing" else feature.date_basis
        suffix = f"_by_{date_basis}" if date_basis is not None else ""
        for days in lookback_days:
            yield feature, days, date_basis, f"{feature.prefix}_{days}d{suffix}"


def market_adjusted_return_column(days: int) -> str:
    return f"market_adjusted_return_{days}d"


def raw_return_column(days: int) -> str:
    return f"raw_return_{days}d"


def company_day_target_columns(lookforward_days: Sequence[int]) -> tuple[str, ...]:
    return tuple(market_adjusted_return_column(days) for days in lookforward_days)


def company_day_feature_fields(
    lookback_days: Sequence[int], *, use_transaction_date_features: bool = True
) -> tuple[pa.Field, ...]:
    """Return ordered predictor fields for the requested lookbacks and date bases."""
    # Keep predictors independent of current pricing data so deployment can score from Form 4 filings.
    windowed_fields = tuple(
        pa.field(name, feature.arrow_type)
        for feature, _, date_basis, name in windowed_purchase_features(lookback_days)
        if use_transaction_date_features or date_basis != "transaction_date"
    )
    coverage_fields = tuple(
        pa.field(purchase_history_coverage_column(days), pa.bool_(), nullable=False) for days in lookback_days
    )
    fields = (
        *windowed_fields,
        pa.field(PURCHASE_FILING_RECENCY_COLUMN, pa.int32()),
        *coverage_fields,
    )
    if not use_transaction_date_features:
        return fields

    # Buyer history and clusters both use transaction-date windows.
    buyer_fields = tuple(pa.field(name, pa.float64()) for name in buyer_history_columns(lookback_days))
    cluster_fields = tuple(pa.field(name, pa.int32()) for _, name in purchase_cluster_windows(lookback_days))
    return (*fields, *buyer_fields, *cluster_fields)


def build_company_day_schema(lookback_days: Sequence[int], lookforward_days: Sequence[int]) -> pa.Schema:
    """Build the full export schema for the requested windows."""
    feature_fields = company_day_feature_fields(lookback_days)
    target_fields = tuple(pa.field(name, pa.float64()) for name in company_day_target_columns(lookforward_days))
    evaluation_fields = tuple(pa.field(raw_return_column(days), pa.float64()) for days in lookforward_days)
    metadata = {
        b"grain": b"one row per CIK and linked regular CRSP trading date",
        b"availability": b"SEC filing date before the CRSP observation date",
        b"security_universe": (b"CRSP common equities with one highest-confidence CIK and one PERMCO per day"),
        b"representative_security": b"Lowest eligible PERMNO per CIK and date for all return horizons",
        b"lookback_days": ",".join(str(days) for days in lookback_days).encode(),
        b"max_data_lookback_days": str(MAX_DATA_LOOKBACK_DAYS).encode(),
        b"sec_coverage_start_date": SEC_COVERAGE_START_DATE.isoformat().encode(),
        b"purchase_history_coverage": (
            b"Each coverage flag indicates whether the full calendar-day window is covered by the SEC source. "
            b"Incomplete windows yield null features. Complete windows with no purchases yield zero counts "
            b"and totals and null averages, ratios, and medians."
        ),
        b"lookforward_days": ",".join(str(days) for days in lookforward_days).encode(),
        b"lookforward_unit": b"calendar_days",
        b"market_adjusted_return_targets": (
            b"Compounded security return minus compounded VWRETD for CRSP sessions after the observation "
            b"date through N calendar days later, inclusive. Verified delisting proceeds, including finalized "
            b"stock and cash-and-stock payments, are treated as cash at valuation and earn zero return for "
            b"the rest of the horizon. "
            b"Null if incomplete. Returns are in decimal units."
        ),
        b"raw_forward_returns": (
            b"Compounded security returns in decimal units for holdout evaluation, with the same calendar "
            b"windows, delisting treatment, and label coverage as the market-adjusted targets."
        ),
        b"delisting_return_policy": b"cash_after_delisting_v1",
        b"insider_purchase_counts": (b"distinct reporting-owner CIKs with filed, valid Form 4 purchases"),
        b"insider_purchase_role_percentages": (
            b"Percentage (0-100) of distinct purchasing reporting owners flagged for the role on any "
            b"qualifying Form 4 in the window. Roles can overlap. Other uses the explicit Form 4 flag. "
            b"Null when the window has no purchasing reporting owners."
        ),
        b"purchase_transaction_counts": b"reported valid Form 4 purchase transaction rows",
        b"purchase_to_prior_holdings_ratios": (
            b"Mean and median of shares purchased divided by pre-transaction shares in the same reported "
            b"position. Only single-owner filings with positive, finite purchase and prior share quantities "
            b"contribute. Null when no transaction in the window qualifies. Ratios are in decimal units."
        ),
        b"position_establishing_purchase_share": (
            b"Fraction of qualifying purchase transactions with zero inferred pre-transaction shares in that "
            b"reported position. Requires a single-owner filing, positive finite purchased shares, and "
            b"nonnegative finite prior shares. Null when no transaction in the window qualifies."
        ),
        b"purchase_date_bases": b"filing_date and transaction_date",
        b"form4_filing_counts": (
            b"Distinct original Form 4 filings in the filing-date window with at least one valid "
            b"non-derivative purchase dated on or before the observation date."
        ),
        b"purchase_filing_recency": (
            b"Calendar days since the latest qualifying purchase filing before the observation date "
            b"across the loaded SEC history. Null when none is known."
        ),
        b"purchase_filing_delay": (
            b"Mean and median calendar-day delay per purchase transaction for filings in each configured "
            b"lookback. Transactions dated after their filing are excluded."
        ),
        **BUYER_HISTORY_METADATA,
    }
    return pa.schema(
        (*_IDENTIFIER_FIELDS, *feature_fields, *target_fields, *evaluation_fields),
        metadata=metadata,
    )


def validate_day_windows(windows: Sequence[int], setting: str, *, max_days: int | None = None) -> None:
    """Validate that windows are distinct positive day counts within the optional limit."""
    if not windows:
        raise ValueError(f"{setting} must contain at least one window")
    if any(isinstance(days, bool) or not isinstance(days, int) or days <= 0 for days in windows):
        raise ValueError(f"{setting} must contain only positive integers")
    if len(set(windows)) != len(windows):
        raise ValueError(f"{setting} must not contain duplicates")
    if max_days is not None and max(windows) > max_days:
        raise ValueError(f"{setting} cannot exceed {max_days} calendar days")
