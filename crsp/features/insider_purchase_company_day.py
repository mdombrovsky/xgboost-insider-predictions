"""Build the insider-purchase company-day feature dataset used by the models.

Each row represents a historically linked issuer on a CRSP trading date.
The lowest eligible common-equity PERMNO represents the issuer and supplies
the nullable forward market-adjusted return targets.
"""

import argparse
import json
import os
import tempfile
from collections import defaultdict
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, nullcontext
from datetime import date, timedelta
from functools import partial
from heapq import merge
from operator import itemgetter
from pathlib import Path
from queue import SimpleQueue
from time import monotonic

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as arrow_csv
import pyarrow.parquet as pq
from pandas.tseries.holiday import USFederalHolidayCalendar
from sqlalchemy import Date, Float, bindparam, text

from common.database import Database
from crsp.features.buyer_history import (
    build_buyer_history_ctes,
    build_purchase_cluster_ctes,
    buyer_history_start_date,
    buyer_history_windows,
    purchase_cluster_windows,
)
from crsp.features.forward_returns import build_forward_returns_ctes as _build_forward_returns_ctes
from crsp.features.forward_returns import (
    previously_labeled,
    raw_return,
    target_delisting_in_horizon,
    target_outcome,
    target_return,
)
from crsp.features.target_coverage import METADATA_KEY, TargetCoverage, audit_columns, write_target_coverage
from features.company_day_schema import (
    PURCHASE_FILING_RECENCY_COLUMN,
    PURCHASE_OWNER_ROLES,
    SEC_COVERAGE_START_DATE,
    build_company_day_schema,
    company_day_target_columns,
    market_adjusted_return_column,
    purchase_history_coverage_column,
    raw_return_column,
    validate_day_windows,
    windowed_purchase_features,
)
from features.config import (
    BUYER_PRIOR_HISTORY_DAYS,
    BUYER_REPEAT_MIN_PURCHASE_DAYS,
    BUYER_ROUTINE_HISTORY_YEARS,
    LOOKBACK_DAYS,
    LOOKFORWARD_DAYS,
    MAX_DATA_LOOKBACK_DAYS,
    MAX_DATA_LOOKFORWARD_DAYS,
)
from features.paths import INSIDER_PURCHASE_COMPANY_DAY_FILE_PATH

validate_day_windows(LOOKBACK_DAYS, "LOOKBACK_DAYS", max_days=MAX_DATA_LOOKBACK_DAYS)

DEFAULT_START_DATE = SEC_COVERAGE_START_DATE
DEFAULT_END_DATE = date(2025, 12, 31)
HIGHEST_CONFIDENCE_LINK = 3
DEFAULT_CHUNK_SIZE = 100_000
DEFAULT_WORKERS = 8

PARQUET_SCHEMA = build_company_day_schema(LOOKBACK_DAYS, LOOKFORWARD_DAYS)
COLUMNS = tuple(PARQUET_SCHEMA.names)
TARGET_COLUMNS = company_day_target_columns(LOOKFORWARD_DAYS)
_ROW_COUNT_COLUMN = "total_rows"
_QUERY_COLUMNS = (*COLUMNS, *audit_columns(LOOKFORWARD_DAYS), _ROW_COUNT_COLUMN)
_POSTGRES_IDENTIFIER_LIMIT = 63
_QUERY_COLUMN_RENAMES = {
    name[:_POSTGRES_IDENTIFIER_LIMIT]: name for name in _QUERY_COLUMNS if len(name) > _POSTGRES_IDENTIFIER_LIMIT
}


def _format_select(expressions):
    return ",\n            ".join(expressions)


def _purchase_window_condition(days, date_basis):
    if date_basis == "filing_date":
        return f"purchase.filing_date >= candidate.date - :lookback_{days}_days"
    if date_basis == "transaction_date":
        return f"purchase.purchase_date >= candidate.date - :lookback_{days}_days"
    raise ValueError(f"Unsupported purchase date basis: {date_basis!r}")


def _complete_window(window_parameter):
    return f"candidate.date - :{window_parameter} >= :sec_coverage_start_date"


# Deduplicate identical (CIK, PERMCO) pairs before checking for ambiguity.
# PostgreSQL can then estimate the security-day filter from a single condition.
_SECURITY_DAY_LINKS_SQL = """
        SELECT
            MIN(cik) AS cik,
            MIN(permco) AS permco,
            permno,
            date
        FROM (
            SELECT DISTINCT
                link.cik,
                daily.permco,
                daily.permno,
                daily.dlycaldt AS date
            FROM crsp.cik_to_cusip AS link
            INNER JOIN crsp.crsp_daily_history AS daily
                ON daily.cusip = link.cusip
                AND (link.cikdate1 IS NULL OR daily.dlycaldt >= link.cikdate1)
                AND (link.cikdate2 IS NULL OR daily.dlycaldt <= link.cikdate2)
            WHERE link.validated = :link_validation
                AND daily.dlycaldt BETWEEN :start_date AND :end_date
                AND daily.securitytype = 'EQTY'
                AND daily.securitysubtype = 'COM'
                AND daily.permco IS NOT NULL
                AND daily.dlydelflg IS DISTINCT FROM 'Y'
        ) AS matches
        GROUP BY permno, date
        HAVING COUNT(*) < 2
"""

_VALID_POSITION_PURCHASE = (
    "filing.owner_count = 1"
    " AND transaction.transaction_shares > 0 AND transaction.transaction_shares < 'Infinity'"
    " AND transaction.shares_owned_before_transaction >= 0"
    " AND transaction.shares_owned_before_transaction < 'Infinity'"
)


def _build_insider_purchase_company_day_query(lookback_days, lookforward_days, *, use_stkdelists=False):
    validate_day_windows(lookback_days, "LOOKBACK_DAYS", max_days=MAX_DATA_LOOKBACK_DAYS)
    validate_day_windows(lookforward_days, "LOOKFORWARD_DAYS")

    aggregate_expressions = defaultdict(list)
    company_columns = ["candidate.cik", "candidate.permno", "candidate.date"]
    export_columns = [
        "feature.cik",
        "security.permco",
        "feature.permno",
        "feature.date",
    ]
    for feature, days, date_basis, name in windowed_purchase_features(lookback_days):
        sql_name = name[:_POSTGRES_IDENTIFIER_LIMIT]
        if date_basis is None:
            source = "filing_date_transaction_feature"
        else:
            source = f"{date_basis}_{feature.grain}_feature"
        window = _purchase_window_condition(days, date_basis or "filing_date")
        aggregate = feature.aggregate_sql.format(window=window)
        aggregate_expressions[source].append(f"{aggregate} AS {sql_name}")
        value = f"{source}.{sql_name}"
        if feature.zero_when_empty:
            value = f"COALESCE({value}, 0)"
        complete = _complete_window(f"lookback_{days}_days")
        company_columns.append(f"CASE WHEN {complete} THEN {value} END AS {sql_name}")
        export_columns.append(f"feature.{sql_name}")

    company_columns.append(f"candidate.date - recency.latest_filing_date AS {PURCHASE_FILING_RECENCY_COLUMN}")
    export_columns.append(f"feature.{PURCHASE_FILING_RECENCY_COLUMN}")
    for days in lookback_days:
        name = purchase_history_coverage_column(days)
        company_columns.append(f"{_complete_window(f'lookback_{days}_days')} AS {name}")
        export_columns.append(f"feature.{name}")
    cluster_windows = purchase_cluster_windows(lookback_days)
    cluster_ctes = ""
    cluster_join = ""
    if cluster_windows:
        cluster_ctes = f"{build_purchase_cluster_ctes(cluster_windows)},"
        cluster_join = "LEFT JOIN purchase_cluster_features USING (cik, date)"
    for source, windows, zero_when_empty in (
        ("buyer_history_features", buyer_history_windows(lookback_days), False),
        ("purchase_cluster_features", cluster_windows, True),
    ):
        for days, name in windows:
            complete = _complete_window(f"lookback_{days}_days")
            value = f"{source}.{name}"
            if zero_when_empty:
                value = f"COALESCE({value}, 0)"
            company_columns.append(f"CASE WHEN {complete} THEN {value} END AS {name}")
            export_columns.append(f"feature.{name}")
    for days in lookforward_days:
        export_columns.append(f"{target_return(days)} AS {market_adjusted_return_column(days)}")
    for days in lookforward_days:
        export_columns.append(f"{raw_return(days)} AS {raw_return_column(days)}")
    for days in lookforward_days:
        export_columns.extend(
            (
                f"CASE WHEN {target_delisting_in_horizon(days)} THEN delisting.event_type "
                f"ELSE 'no_delisting' END AS event_type_{days}d",
                f"{target_outcome(days)} AS status_{days}d",
                f"{previously_labeled(days)} AS previously_labeled_{days}d",
            )
        )
    # Count the materialized candidates in the same query snapshot as the exported rows.
    export_columns.append(f"(SELECT COUNT(*) FROM candidate_company_days) AS {_ROW_COUNT_COLUMN}")

    # Keep owner rows separate from transaction rows. Count distinct qualifying
    # filing IDs from the filing-date transaction rows.
    # Inline the shared purchase filter so each consumer can restrict the dates it needs.
    return f"""
    WITH qualifying_purchases AS NOT MATERIALIZED (
        SELECT
            transaction.id AS transaction_id,
            filing.id AS filing_id,
            filing.company_cik_bigint AS cik,
            filing.filing_date,
            filing.owner_count,
            transaction.transaction_date AS purchase_date,
            transaction.transaction_shares,
            transaction.transaction_price_per_share,
            transaction.transaction_value,
            CASE WHEN transaction.transaction_value > 0 AND transaction.transaction_value < 'Infinity'
                THEN transaction.transaction_value
            END AS positive_purchase_value,
            CASE WHEN {_VALID_POSITION_PURCHASE}
                THEN (
                    transaction.transaction_shares / NULLIF(transaction.shares_owned_before_transaction, 0)
                )::double precision
            END AS purchase_to_prior_holdings_ratio,
            CASE WHEN {_VALID_POSITION_PURCHASE}
                THEN (transaction.shares_owned_before_transaction = 0)::integer
            END AS establishes_reported_position
        FROM sec.sec_filings AS filing
        INNER JOIN sec.non_derivative_transactions AS transaction
            ON transaction.sec_filing_id = filing.id
        WHERE filing.document_type = '4'
            AND filing.filing_date < :end_date
            AND transaction.transaction_code = 'P'
            AND transaction.transaction_acquired_disposed_code = 'A'
            AND NOT transaction.are_amounts_invalid
            AND transaction.transaction_date <= :end_date
    ),
    purchase_transactions AS MATERIALIZED (
        SELECT * FROM qualifying_purchases
        WHERE filing_date >= :history_start_date
    ),
    purchase_owners AS MATERIALIZED (
        SELECT DISTINCT
            purchase.transaction_id,
            purchase.cik,
            purchase.purchase_date,
            purchase.filing_date,
            owner.owner_cik,
            {_format_select(f"owner.is_owner_{role}" for role in PURCHASE_OWNER_ROLES)},
            purchase.owner_count = 1 AS is_single_owner,
            CASE WHEN purchase.owner_count = 1 THEN purchase.positive_purchase_value END AS attributed_value
        FROM purchase_transactions AS purchase
        INNER JOIN sec.filing_report_owners AS owner
            ON owner.sec_filing_id = purchase.filing_id
    ),
    cik_permno_days AS MATERIALIZED ({_SECURITY_DAY_LINKS_SQL}
    ),
    candidate_company_days AS MATERIALIZED (
        -- About 1% of purchase-eligible CIK-days had multiple PERMNOs in the
        -- 2006-2025 audit, so use the lowest PERMNO as a deterministic rule.
        SELECT security.cik, security.date, MIN(security.permno) AS permno
        FROM cik_permno_days AS security
        GROUP BY security.cik, security.date
    ),
    purchase_filing_events AS (
        -- A filing first becomes usable on the following day, or on the
        -- purchase date if a reported transaction date is later than that.
        -- Collapse earlier history into one event per issuer at the range start.
        SELECT cik,
            GREATEST(:start_date, filing_date + 1, purchase_date) AS date,
            MAX(filing_date) AS filing_date
        FROM qualifying_purchases
        GROUP BY cik, GREATEST(:start_date, filing_date + 1, purchase_date)
    ),
    filing_recency AS (
        SELECT cik, date, latest_filing_date
        FROM (
            SELECT cik, date, is_observation,
                MAX(filing_date) OVER (PARTITION BY cik ORDER BY date) AS latest_filing_date
            FROM (
                SELECT cik, date, NULL::date AS filing_date, TRUE AS is_observation
                FROM candidate_company_days
                UNION ALL
                SELECT cik, date, filing_date, FALSE AS is_observation
                FROM purchase_filing_events
            ) AS timeline
        ) AS history
        WHERE is_observation
    ),
    filing_date_transaction_features AS MATERIALIZED (
        SELECT
            candidate.cik,
            candidate.date,
            {_format_select(aggregate_expressions["filing_date_transaction_feature"])}
        FROM candidate_company_days AS candidate
        JOIN purchase_transactions AS purchase
            ON purchase.cik = candidate.cik
            AND purchase.filing_date BETWEEN
                candidate.date - :max_lookback_days
                AND candidate.date - 1
            AND purchase.purchase_date <= candidate.date
        GROUP BY candidate.cik, candidate.date
    ),
    transaction_date_transaction_features AS MATERIALIZED (
        SELECT
            candidate.cik,
            candidate.date,
            {_format_select(aggregate_expressions["transaction_date_transaction_feature"])}
        FROM candidate_company_days AS candidate
        JOIN purchase_transactions AS purchase
            ON purchase.cik = candidate.cik
            AND purchase.purchase_date BETWEEN
                candidate.date - :max_lookback_days
                AND candidate.date - 1
            AND purchase.filing_date < candidate.date
        GROUP BY candidate.cik, candidate.date
    ),
    filing_date_owner_features AS MATERIALIZED (
        SELECT
            candidate.cik,
            candidate.date,
            {_format_select(aggregate_expressions["filing_date_owner_feature"])}
        FROM candidate_company_days AS candidate
        JOIN purchase_owners AS purchase
            ON purchase.cik = candidate.cik
            AND purchase.filing_date BETWEEN
                candidate.date - :max_lookback_days
                AND candidate.date - 1
            AND purchase.purchase_date <= candidate.date
        GROUP BY candidate.cik, candidate.date
    ),
    {build_buyer_history_ctes(lookback_days)},
    {cluster_ctes}
    company_features AS MATERIALIZED (
        SELECT
            {_format_select(company_columns)}
        FROM candidate_company_days AS candidate
        LEFT JOIN filing_date_transaction_features
            AS filing_date_transaction_feature
            USING (cik, date)
        LEFT JOIN transaction_date_transaction_features
            AS transaction_date_transaction_feature
            USING (cik, date)
        LEFT JOIN filing_date_owner_features AS filing_date_owner_feature
            USING (cik, date)
        LEFT JOIN buyer_history_features USING (cik, date)
        LEFT JOIN filing_recency AS recency USING (cik, date)
        {cluster_join}
    ),
    {_build_forward_returns_ctes(lookforward_days, use_stkdelists=use_stkdelists)}
    SELECT
        {_format_select(export_columns)}
    FROM company_features AS feature
    JOIN cik_permno_days AS security USING (permno, date)
    LEFT JOIN security_forward_returns AS stock
        USING (permno, date)
    LEFT JOIN market_forward_returns AS market ON market.date = feature.date
    LEFT JOIN security_forward_delistings AS delisting
        ON delisting.permno = feature.permno AND delisting.date = feature.date
    ORDER BY feature.permno, feature.date
    """


def _feature_query(*, use_stkdelists=False):
    return text(
        _build_insider_purchase_company_day_query(LOOKBACK_DAYS, LOOKFORWARD_DAYS, use_stkdelists=use_stkdelists)
    ).bindparams(bindparam("unresolved_distress_return", value=None, type_=Float))


INSIDER_PURCHASE_COMPANY_DAY_QUERY = _feature_query()
_DELISTINGS_TABLE_EXISTS = text("SELECT to_regclass('crsp.crsp_delistings') IS NOT NULL")
_DELISTINGS_LOADED = text("""
    SELECT EXISTS (
        SELECT 1 FROM crsp.crsp_delistings
        WHERE delistingdt <= :source_forward_end
            AND COALESCE(deldlydt, delistingdt) <= :source_forward_end
    )
""").bindparams(bindparam("source_forward_end", type_=Date))
_EXPORT_SNAPSHOT = text("SELECT pg_export_snapshot()")
_IMPORT_SNAPSHOT = text("SET TRANSACTION SNAPSHOT :snapshot_id")

_LOCK_FEATURE_SOURCES = text("""
    LOCK TABLE sec.sec_filings, sec.non_derivative_transactions, sec.filing_report_owners,
        crsp.crsp_daily_history, crsp.cik_to_cusip IN ACCESS SHARE MODE NOWAIT
""")
_LOCK_DELISTINGS_SOURCE = text("LOCK TABLE crsp.crsp_delistings IN ACCESS SHARE MODE NOWAIT")

_SOURCE_COVERAGE_QUERY = text("""
    SELECT
        EXISTS (
            SELECT 1 FROM sec.sec_filings
            WHERE document_type = '4' AND filing_date <= :sec_start
        ),
        EXISTS (
            SELECT 1 FROM sec.sec_filings
            WHERE document_type = '4' AND filing_date BETWEEN :sec_end AND :source_forward_end
        ),
        EXISTS (
            SELECT 1 FROM crsp.crsp_daily_history WHERE dlycaldt <= :crsp_start
        ),
        EXISTS (
            SELECT 1 FROM crsp.crsp_daily_history WHERE dlycaldt BETWEEN :crsp_end AND :source_forward_end
        )
""").bindparams(
    bindparam("sec_start", type_=Date),
    bindparam("sec_end", type_=Date),
    bindparam("crsp_start", type_=Date),
    bindparam("crsp_end", type_=Date),
    bindparam("source_forward_end", type_=Date),
)
_WEEKDAY = pd.offsets.BusinessDay()
_SEC_FILING_DAY = pd.offsets.CustomBusinessDay(calendar=USFederalHolidayCalendar())
_MAX_FORWARD_DATA_OFFSET = timedelta(days=MAX_DATA_LOOKFORWARD_DAYS)


def parse_date(value):
    try:
        return date.fromisoformat(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"Expected an ISO date (YYYY-MM-DD), received {value!r}.") from error


def parse_positive_int(value):
    try:
        parsed_value = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"Expected a positive integer, received {value!r}.") from error

    if parsed_value <= 0:
        raise argparse.ArgumentTypeError(f"Expected a positive integer, received {value!r}.")
    return parsed_value


def _validate_distress_return(value):
    if value is None:
        return None
    if isinstance(value, bool) or not -1 <= value <= 0:
        raise ValueError("The assumed distress return must be between -1 and 0")
    return float(value)


def parse_distress_return(value):
    try:
        return _validate_distress_return(float(value))
    except ValueError as error:
        raise argparse.ArgumentTypeError("Expected a decimal return between -1 and 0") from error


def _as_arrow_table(frame):
    """Validate and convert a database chunk to the stable output schema."""
    if tuple(frame.columns) != COLUMNS:
        raise ValueError(
            "Unexpected insider-purchase company-day columns: " f"{tuple(frame.columns)!r}; expected {COLUMNS!r}."
        )
    table = pa.Table.from_pandas(
        frame,
        schema=PARQUET_SCHEMA,
        preserve_index=False,
        safe=True,
    )
    return table.replace_schema_metadata(PARQUET_SCHEMA.metadata)


def _validate_company_day_keys(frame):
    keys = pd.MultiIndex.from_frame(frame[["permno", "date"]])
    if keys.has_duplicates:
        raise ValueError("Duplicate (permno, date) in insider-purchase company-day rows")
    if not keys.is_monotonic_increasing:
        raise ValueError("Insider-purchase company-day rows must be sorted by (permno, date)")
    if frame.duplicated(["cik", "date"]).any():
        raise ValueError("Duplicate (cik, date) in insider-purchase company-day rows")


def validate_output_dates(start_date, end_date):
    """Validate the ordering of the requested dates, including SEC warm-up dates."""
    if start_date > end_date:
        raise ValueError("start_date must be on or before end_date")


def _build_query_parameters(
    start_date,
    end_date,
    lookback_days,
):
    validate_day_windows(lookback_days, "LOOKBACK_DAYS", max_days=MAX_DATA_LOOKBACK_DAYS)
    max_lookback_days = max(lookback_days)
    buyer_start = buyer_history_start_date(start_date - timedelta(days=max_lookback_days))
    source_history_start = max(SEC_COVERAGE_START_DATE, start_date - timedelta(days=MAX_DATA_LOOKBACK_DAYS))
    return {
        "start_date": start_date,
        "end_date": end_date,
        "history_start_date": max(source_history_start, buyer_start),
        "source_history_start_date": source_history_start,
        "sec_coverage_start_date": SEC_COVERAGE_START_DATE,
        "buyer_repeat_min_purchase_days": BUYER_REPEAT_MIN_PURCHASE_DAYS,
        "buyer_prior_history_days": BUYER_PRIOR_HISTORY_DAYS,
        "buyer_routine_history_years": BUYER_ROUTINE_HISTORY_YEARS,
        "link_validation": HIGHEST_CONFIDENCE_LINK,
        "max_lookback_days": max_lookback_days,
        **{f"lookback_{days}_days": days for days in lookback_days},
    }


def _validate_source_coverage(connection, query_parameters):
    # The initial CRSP session in 2006 followed the observed New Year's holiday.
    crsp_start = _SEC_FILING_DAY.rollforward(query_parameters["start_date"]).date()
    crsp_end = _WEEKDAY.rollback(query_parameters["end_date"]).date()
    sec_start = _SEC_FILING_DAY.rollforward(query_parameters["history_start_date"]).date()
    sec_end = _SEC_FILING_DAY.rollback(crsp_end - timedelta(days=1)).date()
    boundaries = {
        "sec_start": sec_start,
        "sec_end": sec_end,
        "crsp_start": crsp_start,
        "crsp_end": crsp_end,
        "source_forward_end": query_parameters["end_date"] + _MAX_FORWARD_DATA_OFFSET,
    }
    covered = connection.execute(_SOURCE_COVERAGE_QUERY, boundaries).one()
    requirements = (
        f"an SEC Form 4 filing on or before {sec_start} for lookback history",
        f"an SEC Form 4 filing on or after {sec_end} for the last observation",
        f"a CRSP daily row on or before {crsp_start}",
        f"a CRSP daily row on or after {crsp_end}",
    )
    missing = [requirement for requirement, present in zip(requirements, covered) if not present]
    if missing:
        raise ValueError("Incomplete source date coverage. Missing:\n- " + "\n- ".join(missing))


def _elapsed_time(started_at):
    return timedelta(seconds=int(monotonic() - started_at))


def _calendar_year_ranges(start_date, end_date):
    for year in range(start_date.year, end_date.year + 1):
        yield max(start_date, date(year, 1, 1)), min(end_date, date(year, 12, 31))


def _write_feature_range(connection, writer, date_range, *, query, chunk_size, unresolved_distress_return, progress):
    parameters = _build_query_parameters(*date_range, lookback_days=LOOKBACK_DAYS)
    parameters["unresolved_distress_return"] = unresolved_distress_return
    # Buyer-window estimates can be orders of magnitude too low. Prefer hash or
    # merge joins for the feature query.
    # The connection may already have streaming enabled from an earlier year.
    connection.execute(
        text("SET LOCAL enable_nestloop = off"),
        execution_options={"stream_results": False},
    )
    started_at = monotonic()
    frames = pd.read_sql_query(
        query,
        connection.execution_options(stream_results=True),
        params=parameters,
        coerce_float=False,
        chunksize=chunk_size,
    )
    coverage = TargetCoverage(LOOKFORWARD_DAYS)
    rows = expected_rows = 0
    last_key = None
    write_seconds = 0
    for frame in frames:
        write_started_at = monotonic()
        # Preserve full feature names even when PostgreSQL truncated a SQL alias.
        frame.rename(columns=_QUERY_COLUMN_RENAMES, inplace=True)
        if tuple(frame.columns) != _QUERY_COLUMNS:
            raise ValueError("Unexpected columns from the feature query")
        if frame.empty:
            continue
        if not rows:
            expected_rows = int(frame[_ROW_COUNT_COLUMN].iat[0])
        _validate_company_day_keys(frame)
        first_key = (frame["permno"].iat[0], frame["date"].iat[0])
        if last_key is not None and first_key <= last_key:
            raise ValueError("Company-day chunks must have strictly increasing (permno, date) keys")
        last_key = (frame["permno"].iat[-1], frame["date"].iat[-1])
        writer.write_table(_as_arrow_table(frame.loc[:, COLUMNS]))
        coverage.update(frame)
        rows += len(frame)
        write_seconds += monotonic() - write_started_at

    if rows != expected_rows:
        raise ValueError(f"Expected {expected_rows:,} company-days from PostgreSQL but received {rows:,}.")
    if progress is not None:
        elapsed = monotonic() - started_at
        progress(
            f"[{date_range[0].year}] Wrote {rows:,} rows "
            f"(query and fetch {elapsed - write_seconds:.3f}s, "
            f"write {write_seconds:.3f}s, total {elapsed:.3f}s)."
        )
    return rows, coverage


def _collect_year_results(write_year, jobs, *, workers, progress):
    if workers == 1:
        return [write_year(*job, progress) for job in jobs]

    # Relay progress on the calling thread, even when years finish out of order.
    updates = SimpleQueue()
    worker_progress = updates.put if progress is not None else None
    results = []
    # ~99% of runtime is spent querying PostgreSQL, which executes outside Python GIL, so its fine to use thread pool
    executor = ThreadPoolExecutor(max_workers=workers)
    try:
        for job in jobs:
            future = executor.submit(write_year, *job, worker_progress)
            future.add_done_callback(updates.put)
        while len(results) < len(jobs):
            update = updates.get()
            if isinstance(update, Future):
                results.append(update.result())
            else:
                progress(update)
    finally:
        executor.shutdown(wait=True, cancel_futures=True)
    return results


def _write_year_parts(
    engine, source_connection, work_dir, year_ranges, write_range, *, workers, progress, use_stkdelists
):
    # Keep the exporting transaction open until all workers finish importing it.
    snapshot_id = source_connection.execute(_EXPORT_SNAPSHOT).scalar_one() if workers > 1 else None
    year_paths = [work_dir / f"year-{first_day.year}.parquet" for first_day, _ in year_ranges]

    def write_year(date_range, year_path, report):
        first_day, last_day = date_range
        if report is not None:
            report(f"[{first_day.year}] Querying {first_day} through {last_day}.")
        connection_scope = engine.connect() if workers > 1 else nullcontext(source_connection)
        with connection_scope as connection:
            if workers > 1:
                connection.execution_options(isolation_level="REPEATABLE READ")
                connection.execute(_IMPORT_SNAPSHOT, {"snapshot_id": snapshot_id})
                # Fail promptly if a queued TRUNCATE would block behind the source transaction.
                connection.execute(_LOCK_FEATURE_SOURCES)
                if use_stkdelists:
                    connection.execute(_LOCK_DELISTINGS_SOURCE)
            with pq.ParquetWriter(year_path, PARQUET_SCHEMA, compression="zstd") as writer:
                return write_range(connection, writer, date_range, progress=report)

    jobs = list(zip(year_ranges, year_paths, strict=True))
    results = _collect_year_results(write_year, jobs, workers=workers, progress=progress)
    rows_written = 0
    coverage = TargetCoverage(LOOKFORWARD_DAYS)
    for rows, year_coverage in results:
        rows_written += rows
        coverage.counts.update(year_coverage.counts)
    return year_paths, rows_written, coverage


def _security_batches(parquet, batch_size):
    for batch in parquet.iter_batches(batch_size=batch_size):
        security_runs = pc.run_end_encode(batch.column("permno"))
        offset = 0
        for permno, end in zip(security_runs.values.to_pylist(), security_runs.run_ends.to_pylist()):
            yield permno, batch.slice(offset, end - offset)
            offset = end


def _write_merged_years(writer, year_paths, chunk_size):
    """Merge files supplied in calendar order, preserving the date order within each PERMNO."""
    batch_size = max(1, chunk_size // len(year_paths))
    pending_batches = []
    pending_rows = 0
    rows_written = 0
    with ExitStack() as files:
        year_batches = (_security_batches(files.enter_context(pq.ParquetFile(path)), batch_size) for path in year_paths)
        # heapq.merge preserves input order for ties, so each PERMNO's years stay in date order.
        for _, batch in merge(*year_batches, key=itemgetter(0)):
            while batch.num_rows:
                take = min(chunk_size - pending_rows, batch.num_rows)
                pending_batches.append(batch.slice(0, take))
                pending_rows += take
                batch = batch.slice(take)
                if pending_rows == chunk_size:
                    writer.write_table(pa.Table.from_batches(pending_batches, schema=PARQUET_SCHEMA))
                    rows_written += pending_rows
                    pending_batches.clear()
                    pending_rows = 0
    if pending_rows:
        writer.write_table(pa.Table.from_batches(pending_batches, schema=PARQUET_SCHEMA))
    return rows_written + pending_rows


def write_insider_purchase_company_day_parquet(
    engine,
    output_path,
    start_date,
    end_date,
    chunk_size=DEFAULT_CHUNK_SIZE,
    *,
    workers=DEFAULT_WORKERS,
    allow_empty=False,
    write_csv=False,
    unresolved_distress_return=None,
    progress=None,
):
    """Write each calendar year in one pass and publish one ordered Parquet file.

    The chunk size limits the rows fetched and written at a time.
    With write_csv, also publish the same data beside the Parquet file as CSV.
    """
    validate_output_dates(start_date, end_date)
    unresolved_distress_return = _validate_distress_return(unresolved_distress_return)
    if isinstance(workers, bool) or not isinstance(workers, int) or workers < 1:
        raise ValueError("workers must be a positive integer")
    if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size < 1:
        raise ValueError("chunk_size must be a positive integer")
    year_ranges = tuple(_calendar_year_ranges(start_date, end_date))
    workers = min(workers, len(year_ranges))

    output_path = Path(output_path)
    csv_path = output_path.with_suffix(".csv") if write_csv else None
    if csv_path is not None:
        if csv_path == output_path:
            raise ValueError("Choose a Parquet output path with a different extension from .csv when using --csv.")
        if csv_path.is_dir() and not csv_path.is_symlink():
            raise ValueError(f"CSV output path is a directory ({csv_path}).")
    if progress is not None:
        progress(f"Preparing export for {start_date} through {end_date} to {output_path}.")
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(dir=output_path.parent, prefix=f".{output_path.name}.") as directory:
        work_dir = Path(directory)
        temporary_path = work_dir / "export.parquet"
        temporary_path.touch(mode=0o600)
        year_paths = []
        with pq.ParquetWriter(temporary_path, PARQUET_SCHEMA, compression="zstd") as writer:
            # All years and source checks use the same PostgreSQL snapshot.
            with engine.connect() as connection:
                connection.execution_options(isolation_level="REPEATABLE READ")
                if workers > 1:
                    # Keep source tables stable across worker transactions, including between waves of jobs.
                    connection.execute(_LOCK_FEATURE_SOURCES)
                _validate_source_coverage(connection, _build_query_parameters(start_date, end_date, LOOKBACK_DAYS))
                use_stkdelists = (
                    connection.execute(_DELISTINGS_TABLE_EXISTS).scalar_one()
                    and connection.execute(
                        _DELISTINGS_LOADED, {"source_forward_end": end_date + _MAX_FORWARD_DATA_OFFSET}
                    ).scalar_one()
                )
                write_range = partial(
                    _write_feature_range,
                    query=_feature_query(use_stkdelists=use_stkdelists),
                    chunk_size=chunk_size,
                    unresolved_distress_return=unresolved_distress_return,
                )
                if len(year_ranges) == 1:
                    if progress is not None:
                        progress("Source checks passed. Running the PostgreSQL feature query.")
                    rows_written, coverage = write_range(connection, writer, year_ranges[0], progress=progress)
                else:
                    if progress is not None:
                        progress(
                            f"Source checks passed. Exporting {len(year_ranges)} calendar-year ranges "
                            f"with up to {workers} concurrent queries."
                        )
                    year_paths, rows_written, coverage = _write_year_parts(
                        engine,
                        connection,
                        work_dir,
                        year_ranges,
                        write_range,
                        workers=workers,
                        progress=progress,
                        use_stkdelists=use_stkdelists,
                    )

            if year_paths:
                if progress is not None:
                    progress(f"Merging {rows_written:,} rows from {len(year_paths)} calendar-year ranges.")
                if _write_merged_years(writer, year_paths, chunk_size) != rows_written:
                    raise ValueError("The merged export row count differs from the sum of its yearly parts.")
            report = coverage.report(
                start_date,
                end_date,
                use_stkdelists=use_stkdelists,
                unresolved_distress_return=unresolved_distress_return,
            )
            writer.add_key_value_metadata({METADATA_KEY: json.dumps(report)})

        if rows_written == 0 and not allow_empty:
            raise ValueError("No eligible company-days found. Use --allow-empty to publish an empty export.")

        if csv_path is not None:
            if progress is not None:
                progress(f"Writing CSV to {csv_path}.")
            temporary_csv_path = work_dir / "export.csv"
            temporary_csv_path.touch(mode=0o600)
            with (
                pq.ParquetFile(temporary_path) as parquet,
                arrow_csv.CSVWriter(temporary_csv_path, parquet.schema_arrow) as csv_writer,
            ):
                for batch in parquet.iter_batches():
                    csv_writer.write_batch(batch)
        os.replace(temporary_path, output_path)
        if csv_path is not None:
            os.replace(temporary_csv_path, csv_path)

    if progress is not None:
        progress(f"Published {rows_written:,} rows to {output_path}.")
        if csv_path is not None:
            progress(f"Published {rows_written:,} rows to {csv_path}.")
    return rows_written


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description=(
            "Build insider-purchase features and calendar-day forward return targets for each "
            "historically linked issuer and CRSP trading date."
        )
    )
    parser.add_argument("--start-date", type=parse_date, default=DEFAULT_START_DATE)
    parser.add_argument("--end-date", type=parse_date, default=DEFAULT_END_DATE)
    parser.add_argument(
        "--output",
        type=Path,
        default=INSIDER_PURCHASE_COMPANY_DAY_FILE_PATH,
    )
    parser.add_argument(
        "--csv",
        action="store_true",
        help="Also write a CSV with the same base name beside the Parquet output.",
    )
    parser.add_argument(
        "--chunk-size",
        type=parse_positive_int,
        default=DEFAULT_CHUNK_SIZE,
        help="Maximum rows fetched and written at a time (default: %(default)s).",
    )
    parser.add_argument(
        "--workers",
        type=parse_positive_int,
        default=DEFAULT_WORKERS,
        help="Maximum concurrent yearly queries (default: %(default)s). Use 1 for a sequential export.",
    )
    parser.add_argument(
        "--allow-empty",
        action="store_true",
        help="Publish an empty dataset when source coverage is sufficient.",
    )
    parser.add_argument(
        "--coverage-report",
        type=Path,
        help="Also write the Parquet target coverage report as JSON.",
    )
    parser.add_argument(
        "--unresolved-distress-return",
        type=parse_distress_return,
        help="Optional terminal return assumption for unresolved distress exits in a sensitivity export.",
    )
    args = parser.parse_args(argv)

    try:
        validate_output_dates(args.start_date, args.end_date)
    except ValueError as error:
        parser.error(str(error))
    if args.coverage_report:
        coverage_path = args.coverage_report.resolve()
        if coverage_path == args.output.resolve():
            parser.error("--coverage-report and --output must identify different files")
        if args.csv and coverage_path == args.output.with_suffix(".csv").resolve():
            parser.error("--coverage-report must use a different path from the CSV output")
    if (
        args.unresolved_distress_return is not None
        and args.output.resolve() == INSIDER_PURCHASE_COMPANY_DAY_FILE_PATH.resolve()
    ):
        parser.error("Pass a separate --output for an assumed distress return")
    return args


def main(argv=None):
    args = parse_args(argv)
    started_at = monotonic()
    database = Database()
    try:
        write_insider_purchase_company_day_parquet(
            database.engine,
            args.output,
            args.start_date,
            args.end_date,
            args.chunk_size,
            workers=args.workers,
            allow_empty=args.allow_empty,
            write_csv=args.csv,
            unresolved_distress_return=args.unresolved_distress_return,
            progress=partial(print, flush=True),
        )
        if args.coverage_report:
            write_target_coverage(args.output, args.coverage_report)
    except ValueError as error:
        raise SystemExit(str(error)) from error
    finally:
        database.close()
    print(f"Total elapsed time {_elapsed_time(started_at)}.", flush=True)


if __name__ == "__main__":
    main()
