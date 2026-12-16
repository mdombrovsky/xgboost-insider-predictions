"""Point-in-time purchase history at the issuer and reporting-owner grain."""

from datetime import date, timedelta

from features.config import (
    BUYER_PRIOR_HISTORY_DAYS,
    BUYER_REPEAT_MIN_PURCHASE_DAYS,
    BUYER_ROUTINE_HISTORY_YEARS,
)

_PURCHASE_CLUSTER_DAYS = 7


_BUYER_HISTORY_FEATURES = (
    (
        "repeated_purchase_buyer_share",
        "AVG(CAST(purchase_day_count >= :buyer_repeat_min_purchase_days AS integer)) FILTER (WHERE {window})",
    ),
    ("inactive_buyer_share", "AVG(CAST(inactive AS integer)) FILTER (WHERE {window})"),
    ("inactivity_history_buyer_share", "AVG(CAST(inactive IS NOT NULL AS integer)) FILTER (WHERE {window})"),
    ("nonroutine_buyer_share", "AVG(CAST(NOT routine AS integer)) FILTER (WHERE {window})"),
    (
        "nonroutine_purchase_value_share",
        "COALESCE(SUM(purchase_value) FILTER (WHERE {window} AND NOT routine), 0)"
        " / NULLIF(SUM(purchase_value) FILTER (WHERE {window} AND routine IS NOT NULL), 0)",
    ),
    ("routine_unknown_buyer_share", "AVG(CAST(routine IS NULL AS integer)) FILTER (WHERE {window})"),
)

BUYER_HISTORY_METADATA = {
    b"buyer_recent_windows": b"Complete calendar days by transaction date with filing date before observation",
    b"buyer_repeated_purchasing": (
        f"Share of recent buyers with purchases on at least {BUYER_REPEAT_MIN_PURCHASE_DAYS} distinct transaction dates"
    ).encode(),
    b"buyer_prior_history_days": str(BUYER_PRIOR_HISTORY_DAYS).encode(),
    b"buyer_inactivity": (
        b"No purchases in the prior nonoverlapping window among buyers who made and disclosed a "
        b"qualifying purchase for this issuer by the start of that window."
    ),
    b"buyer_routine_history_years": str(BUYER_ROUTINE_HISTORY_YEARS).encode(),
    b"buyer_routine": (
        b"A purchase in the same calendar month as the buyer's latest recent purchase in each prior year. "
        b"Classifiable if the loaded history shows a qualifying purchase made and disclosed for this issuer by the "
        b"start of the oldest comparison month. Nonroutine buyer and value shares use only classifiable buyers. "
        b"The unknown share is the fraction of all recent buyers with insufficient history."
    ),
    b"buyer_dollar_attribution": (
        b"Positive purchase value from single-owner filings. Joint filing share divides positive joint "
        b"filing purchase value by all positive purchase value at the transaction grain."
    ),
    b"purchase_clusters": (
        f"Maximum distinct buyers in any {_PURCHASE_CLUSTER_DAYS} consecutive calendar days entirely within "
        "the lookback by transaction date. Only single-owner purchase filings disclosed before the observation "
        "date count. Zero when no complete span contains a qualifying buyer."
    ).encode(),
}


def buyer_history_start_date(earliest_recent_date):
    """Return the oldest purchase date needed by either comparison window."""
    prior_start = earliest_recent_date - timedelta(days=BUYER_PRIOR_HISTORY_DAYS)
    routine_start = date(
        earliest_recent_date.year - BUYER_ROUTINE_HISTORY_YEARS, earliest_recent_date.month, 1
    )
    return min(prior_start, routine_start)


def buyer_history_columns(lookback_days):
    return tuple(name for _, name in buyer_history_windows(lookback_days))


def buyer_history_windows(lookback_days):
    return tuple((days, name) for days, name, _ in _buyer_history_aggregates(lookback_days))


def purchase_cluster_windows(lookback_days):
    return tuple(
        (days, f"max_distinct_buyers_{_PURCHASE_CLUSTER_DAYS}d_within_{days}d")
        for days in lookback_days
        if days != _PURCHASE_CLUSTER_DAYS
    )


def build_purchase_cluster_ctes(windows):
    max_lookback = max(days for days, _ in windows)
    aggregates = ",\n            ".join(
        f"MAX(buyer_count) FILTER (WHERE span_start >= date - :lookback_{days}_days) AS {name}"
        for days, name in windows
    )
    # Each known purchase can belong to at most seven spans, one per possible start date.
    return f"""
    purchase_cluster_span_counts AS (
        SELECT purchase.cik, purchase.date, span.span_start, COUNT(DISTINCT purchase.owner_cik)::integer AS buyer_count
        FROM recent_buyer_purchase_days AS purchase
        CROSS JOIN LATERAL (
            SELECT purchase.purchase_date - day_offset AS span_start
            FROM generate_series(0, {_PURCHASE_CLUSTER_DAYS - 1}) AS offsets(day_offset)
        ) AS span
        WHERE purchase.has_single_owner_filing
            AND span.span_start BETWEEN purchase.date - :lookback_{max_lookback}_days
                AND purchase.date - {_PURCHASE_CLUSTER_DAYS}
        GROUP BY purchase.cik, purchase.date, span.span_start
    ),
    purchase_cluster_features AS (
        SELECT cik, date,
            {aggregates}
        FROM purchase_cluster_span_counts
        GROUP BY cik, date
    )
    """


def _buyer_history_aggregates(lookback_days):
    for prefix, expression in _BUYER_HISTORY_FEATURES:
        for days in lookback_days:
            yield (
                days,
                f"{prefix}_{days}d_by_transaction_date",
                expression.format(window=f"lookback_days = :lookback_{days}_days"),
            )


def build_buyer_history_ctes(lookback_days):
    windows = ", ".join(f"(:lookback_{days}_days)" for days in lookback_days)
    aggregates = ",\n            ".join(
        f"CAST({expression} AS double precision) AS {name}"
        for _, name, expression in _buyer_history_aggregates(lookback_days)
    )
    # Aggregate duplicate purchase dates only after filtering by their individual filing dates.
    # For routine status, the latest filing date across the comparison months controls availability.
    return f"""
    buyer_purchase_days AS MATERIALIZED (
        SELECT cik, owner_cik, purchase_date, filing_date, SUM(attributed_value) AS purchase_value,
            BOOL_OR(is_single_owner) AS has_single_owner_filing
        FROM purchase_owners
        WHERE purchase_date >= :history_start_date
            AND filing_date < :end_date
            AND cik IN (SELECT cik FROM candidate_company_days)
        GROUP BY cik, owner_cik, purchase_date, filing_date
    ),
    recent_buyer_purchase_days AS (
        SELECT candidate.cik, candidate.date, purchase.owner_cik, purchase.purchase_date,
            SUM(purchase.purchase_value) AS purchase_value,
            BOOL_OR(purchase.has_single_owner_filing) AS has_single_owner_filing
        FROM candidate_company_days AS candidate
        JOIN buyer_purchase_days AS purchase ON purchase.cik = candidate.cik
            AND purchase.purchase_date >= candidate.date - :max_lookback_days
            AND purchase.purchase_date < candidate.date
            AND purchase.filing_date < candidate.date
        GROUP BY candidate.cik, candidate.date, purchase.owner_cik, purchase.purchase_date
    ),
    buyer_windows AS MATERIALIZED (
        SELECT recent.cik, recent.date, recent.owner_cik, windows.lookback_days,
            recent.date - windows.lookback_days AS recent_start,
            recent.date - windows.lookback_days - :buyer_prior_history_days AS prior_start,
            CAST(DATE_TRUNC('month', MAX(recent.purchase_date)) AS date) AS purchase_month,
            COUNT(*) AS purchase_day_count,
            SUM(recent.purchase_value) AS purchase_value
        FROM recent_buyer_purchase_days AS recent
        CROSS JOIN (VALUES {windows}) AS windows(lookback_days)
        WHERE recent.purchase_date >= recent.date - windows.lookback_days
        GROUP BY recent.cik, recent.date, recent.owner_cik, windows.lookback_days
    ),
    buyer_first_purchases AS (
        SELECT buyer.cik, buyer.owner_cik,
            MIN(GREATEST(purchase.filing_date, purchase.purchase_date)) AS first_purchase_available_date
        FROM (SELECT DISTINCT cik, owner_cik FROM buyer_windows) AS buyer
        JOIN qualifying_purchases AS purchase ON purchase.cik = buyer.cik
        JOIN sec.filing_report_owners AS owner ON owner.sec_filing_id = purchase.filing_id
            AND owner.owner_cik = buyer.owner_cik
        WHERE purchase.filing_date >= :source_history_start_date
            AND purchase.purchase_date >= :source_history_start_date
        GROUP BY buyer.cik, buyer.owner_cik
    ),
    buyers_with_prior_purchases AS (
        SELECT DISTINCT buyer.cik, buyer.date, buyer.owner_cik, buyer.lookback_days
        FROM buyer_windows AS buyer
        JOIN buyer_purchase_days AS purchase USING (cik, owner_cik)
        WHERE buyer.prior_start >= :history_start_date
            AND purchase.purchase_date >= buyer.prior_start
            AND purchase.purchase_date < buyer.recent_start
            AND purchase.filing_date < buyer.date
    ),
    buyer_purchase_months AS (
        SELECT cik, owner_cik, CAST(DATE_TRUNC('month', purchase_date) AS date) AS purchase_month,
            MIN(filing_date) AS first_purchase_filing_date
        FROM buyer_purchase_days
        GROUP BY cik, owner_cik, CAST(DATE_TRUNC('month', purchase_date) AS date)
    ),
    buyer_seasonal_history AS (
        SELECT cik, owner_cik, purchase_month,
            CASE WHEN COUNT(*) OVER season = :buyer_routine_history_years
                THEN MAX(first_purchase_filing_date) OVER season
            END AS routine_known_date
        FROM buyer_purchase_months
        WINDOW season AS (
            PARTITION BY cik, owner_cik, EXTRACT(MONTH FROM purchase_month)
            ORDER BY CAST(EXTRACT(YEAR FROM purchase_month) AS integer)
            RANGE BETWEEN :buyer_routine_history_years PRECEDING AND 1 PRECEDING
        )
    ),
    buyer_window_features AS (
        SELECT buyer.cik, buyer.date, buyer.lookback_days, buyer.purchase_day_count, buyer.purchase_value,
            CASE WHEN first_purchase.first_purchase_available_date <= buyer.prior_start
                THEN prior.owner_cik IS NULL
            END AS inactive,
            CASE WHEN first_purchase.first_purchase_available_date <=
                buyer.purchase_month - MAKE_INTERVAL(years => :buyer_routine_history_years)
                THEN COALESCE(season.routine_known_date < buyer.date, FALSE)
            END AS routine
        FROM buyer_windows AS buyer
        LEFT JOIN buyer_first_purchases AS first_purchase USING (cik, owner_cik)
        LEFT JOIN buyers_with_prior_purchases AS prior USING (cik, date, owner_cik, lookback_days)
        LEFT JOIN buyer_seasonal_history AS season USING (cik, owner_cik, purchase_month)
    ),
    buyer_history_features AS (
        SELECT cik, date,
            {aggregates}
        FROM buyer_window_features
        GROUP BY cik, date
    )
    """
