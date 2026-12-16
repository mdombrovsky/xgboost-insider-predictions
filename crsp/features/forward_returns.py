"""Construct CRSP return targets for calendar-day horizons."""

from features.config import MAX_DATA_LOOKFORWARD_DAYS

_OTHER_DISTRESS_REASONS = "'DELQ', 'EQRQ', 'FING', 'INSC', 'INSF', 'LP'"


def _log_gross_return(daily_return):
    return f"CAST(LN(CAST(1.0 + NULLIF({daily_return}, -1) AS double precision)) AS numeric)"


def _compound_window(window, expected_count):
    return f"""CASE
                WHEN COUNT(daily_return) OVER {window} <> {expected_count} THEN NULL
                WHEN COUNT(*) FILTER (WHERE daily_return = -1) OVER {window} > 0 THEN 0.0
                ELSE COALESCE(EXP(CAST(SUM(log_gross_return) OVER {window} AS double precision)), 1.0)
            END"""


def _build_compounded_returns_query(source, lookforward_days, *, by_security):
    keys = ("permno", "date") if by_security else ("date",)
    partition = "PARTITION BY permno " if by_security else ""
    columns = list(keys)
    if not by_security:
        columns.append("MAX(date) OVER () AS last_market_date")
    windows = []
    for days in lookforward_days:
        horizon = f"horizon_{days}d"
        session_count = f"COUNT(*) OVER {horizon}"
        columns.extend(
            (
                f"{_compound_window(horizon, session_count)} AS gross_return_{days}d",
                f"{session_count} AS session_count_{days}d",
            )
        )
        windows.append(
            f"{horizon} AS ({partition}ORDER BY date "
            f"RANGE BETWEEN INTERVAL '1 day' FOLLOWING AND INTERVAL '{days} days' FOLLOWING)"
        )

    return f"""
        SELECT {", ".join(columns)}
        FROM (
            SELECT {", ".join(keys)}, daily_return,
                {_log_gross_return("daily_return")} AS log_gross_return
            FROM {source}
        ) AS returns
        WINDOW {", ".join(windows)}
    """


# Price-based delisting returns can be stored on the next market date even
# when their valuation spans several sessions. DD and MR provide no date.
_MAX_DELISTING_DURATION_SESSIONS = 10
_DELISTING_DURATION = f"""
    CASE
        WHEN daily.dlyretmissflg = 'NA' AND daily.dlydelflg = 'Y'
            AND daily.dlyprcflg = 'DP' AND daily.dlyprc > 0 AND daily.dlyprc < 'Infinity' THEN
            CASE daily.dlyretdurflg
                WHEN 'D1' THEN 1 WHEN 'D2' THEN 1 WHEN 'D3' THEN 1
                WHEN 'D4' THEN 1 WHEN 'DU' THEN 1
                WHEN 'P1' THEN 2 WHEN 'P2' THEN 3 WHEN 'P3' THEN 4
                WHEN 'P4' THEN 5 WHEN 'P5' THEN 6 WHEN 'P6' THEN 7
                WHEN 'P7' THEN 8 WHEN 'P8' THEN 9 WHEN 'P9' THEN {_MAX_DELISTING_DURATION_SESSIONS}
            END
    END
"""


def _build_delistings_query(use_stkdelists, data_cutoff):
    daily_query = """
        SELECT daily.permno, daily.last_trade_date, daily.last_session,
            daily.action, daily.reason, daily.terminal_return, valuation.date AS valuation_date
        FROM daily_delistings AS daily
        LEFT JOIN market_sessions AS valuation ON valuation.session = daily.last_session + daily.duration
    """
    if not use_stkdelists:
        return f"security_delistings AS ({daily_query}),"

    # Keep known exits whose payoff is still unobserved at the data cutoff.
    return f"""
    stkdelist_candidates AS MATERIALIZED (
        SELECT DISTINCT event.permno, event.delistingdt AS last_trade_date, market.session AS last_session,
            event.deldlydt AS recorded_date,
            event.delactiontype AS action, event.delreasontype AS reason,
            CASE
                WHEN event.delret >= -1 AND event.delret < 'Infinity'
                    AND COALESCE(event.delretmisstype, 'NA') = 'NA'
                    AND event.delstatustype IN ('FPAY', 'VCL', 'NFC', 'NDC')
                    AND event.delamtdt BETWEEN event.delistingdt AND {data_cutoff}
                    AND (
                        event.delpaymenttype IN ('CASH', 'PRCF', 'DW')
                        OR (event.delpaymenttype IN ('STK', 'CST')
                            AND event.delstatustype = 'FPAY' AND event.delnextprcflg = 'DA')
                        OR (event.delnextprcflg = 'TR'
                            AND event.delnextdt BETWEEN event.delistingdt AND event.delamtdt)
                        OR (event.delret = -1 AND event.delstatustype IN ('NFC', 'NDC'))
                    )
                THEN event.delret
            END AS terminal_return,
            CASE WHEN event.delamtdt <= {data_cutoff} THEN event.delamtdt END AS valuation_date
        FROM security_return_ranges AS bounds
        JOIN crsp.crsp_delistings AS event ON event.permno = bounds.permno
            AND event.delistingdt BETWEEN bounds.first_date AND bounds.forward_end_date
        JOIN market_sessions AS market ON market.date = event.delistingdt
        WHERE COALESCE(event.deldlydt, event.delistingdt) <= {data_cutoff}
            AND COALESCE(event.delpaymenttype, '') <> 'MAF'
    ),
    stkdelist_events AS (
        -- The imported table permits multiple rows per security and date.
        -- Retain conflicting exits as unresolved instead of choosing a payoff.
        SELECT permno, last_trade_date, last_session,
            CASE WHEN MIN(action) = MAX(action) THEN MIN(action) END AS action,
            CASE WHEN MIN(reason) = MAX(reason) THEN MIN(reason) END AS reason,
            CASE WHEN COUNT(*) = 1 THEN MAX(terminal_return) END AS terminal_return,
            CASE WHEN COUNT(*) = 1 THEN MAX(valuation_date) END AS valuation_date
        FROM stkdelist_candidates
        GROUP BY permno, last_trade_date, last_session
    ),
    security_delistings AS (
        SELECT permno, last_trade_date, last_session, action, reason, terminal_return, valuation_date
        FROM stkdelist_events
        UNION ALL
        {daily_query}
        WHERE NOT EXISTS (
            SELECT 1 FROM stkdelist_candidates AS event
            WHERE event.permno = daily.permno
                AND (event.last_trade_date = daily.last_trade_date OR event.recorded_date = daily.recorded_date)
        )
    ),
    """


def build_forward_returns_ctes(lookforward_days, *, use_stkdelists=False):
    longest_horizon = max(lookforward_days)
    if longest_horizon > MAX_DATA_LOOKFORWARD_DAYS:
        raise ValueError(f"LOOKFORWARD_DAYS cannot exceed {MAX_DATA_LOOKFORWARD_DAYS} calendar days")
    market_return_cutoff = f"CAST(:end_date AS date) + {longest_horizon}"
    data_cutoff = f"CAST(:end_date AS date) + {MAX_DATA_LOOKFORWARD_DAYS}"
    market_query = _build_compounded_returns_query("market_sessions", lookforward_days, by_security=False)
    security_query = _build_compounded_returns_query("security_daily_returns", lookforward_days, by_security=True)

    return f"""
    market_dates AS (
        SELECT dlycaldt AS date,
            CASE
                WHEN MIN(vwretd) = MAX(vwretd) AND MIN(vwretd) >= -1
                    AND MAX(vwretd) < 'Infinity' THEN MIN(vwretd)
            END AS daily_return
        FROM crsp.crsp_daily_history
        WHERE dlycaldt BETWEEN :start_date AND {market_return_cutoff}
        GROUP BY dlycaldt
        UNION ALL
        -- Shorter horizons can use later sessions within the data cutoff to
        -- establish coverage and resolve synthetic exits and valuations.
        SELECT date, NULL AS daily_return
        FROM (
            SELECT DISTINCT dlycaldt AS date
            FROM crsp.crsp_daily_history
            WHERE dlycaldt > {market_return_cutoff}
                AND dlycaldt <= {data_cutoff}
            ORDER BY dlycaldt
            LIMIT {_MAX_DELISTING_DURATION_SESSIONS}
        ) AS valuation_sessions
    ),
    market_sessions AS MATERIALIZED (
        -- Include the first session after the longest horizon to identify synthetic
        -- delisting rows anchored to the last close inside the horizon.
        SELECT date, session, previous_date, daily_return,
            MAX(COALESCE(next_date, date)) OVER lookahead AS forward_end_date
        FROM (
            SELECT
                date,
                ROW_NUMBER() OVER trading_dates AS session,
                LAG(date) OVER trading_dates AS previous_date,
                LEAD(date) OVER trading_dates AS next_date,
                daily_return
            FROM market_dates
            WINDOW trading_dates AS (ORDER BY date)
        ) AS dates
        WINDOW lookahead AS (
            ORDER BY date RANGE BETWEEN CURRENT ROW AND INTERVAL '{longest_horizon} days' FOLLOWING
        )
    ),
    security_return_ranges AS MATERIALIZED (
        SELECT bounds.permno, bounds.first_date, last_observation.forward_end_date
        FROM (
            SELECT security.permno, MIN(security.date) AS first_date, MAX(security.date) AS last_date
            FROM candidate_company_days AS security
            GROUP BY security.permno
        ) AS bounds
        JOIN market_sessions AS last_observation ON last_observation.date = bounds.last_date
    ),
    security_daily_returns AS MATERIALIZED (
        SELECT
            daily.permno,
            market.date,
            market.session,
            market.previous_date,
            CASE
                WHEN MIN(daily.dlyret) = MAX(daily.dlyret) AND MIN(daily.dlyret) >= -1
                    AND MAX(daily.dlyret) < 'Infinity'
                    AND COUNT(daily.dlyret) FILTER (WHERE daily.dlyprevdt = market.previous_date)
                        = COUNT(*) THEN MIN(daily.dlyret)
            END AS daily_return,
            COUNT(*) FILTER (WHERE daily.dlydelflg = 'Y') > 0 AS is_delisting_row,
            CASE
                WHEN COUNT(({_DELISTING_DURATION})) = COUNT(*)
                    AND MIN(({_DELISTING_DURATION})) = MAX(({_DELISTING_DURATION}))
                THEN MIN(({_DELISTING_DURATION}))
            END AS delisting_duration,
            MIN(daily.delactiontype) FILTER (WHERE market.date = daily.securityenddt
                AND daily.delactiontype NOT IN ('N/A', 'UNAV', '')
                AND COALESCE(daily.delpaymenttype, '') <> 'MAF') AS last_trade_action,
            MIN(daily.delreasontype) FILTER (WHERE market.date = daily.securityenddt) AS last_trade_reason
        FROM security_return_ranges AS bounds
        INNER JOIN crsp.crsp_daily_history AS daily
            ON daily.permno = bounds.permno
            AND daily.dlycaldt BETWEEN bounds.first_date AND bounds.forward_end_date
        INNER JOIN market_sessions AS market ON market.date = daily.dlycaldt
        WHERE daily.dlycaldt BETWEEN :start_date AND {data_cutoff}
        GROUP BY daily.permno, market.date, market.session, market.previous_date
    ),
    daily_delistings AS MATERIALIZED (
        SELECT permno, last_trade_date, last_session, MAX(recorded_date) AS recorded_date,
            MAX(action) AS action, MAX(reason) AS reason, MAX(duration) AS duration,
            MAX(terminal_return) AS terminal_return
        FROM (
            SELECT permno, date AS last_trade_date, session AS last_session, NULL AS recorded_date,
                last_trade_action AS action, last_trade_reason AS reason, NULL AS duration,
                NULL AS terminal_return
            FROM security_daily_returns WHERE last_trade_action IS NOT NULL
            UNION ALL
            SELECT permno, previous_date, session - 1, date, NULL, NULL,
                delisting_duration, CASE WHEN delisting_duration IS NOT NULL THEN daily_return END
            FROM security_daily_returns WHERE is_delisting_row AND previous_date IS NOT NULL
        ) AS evidence
        GROUP BY permno, last_trade_date, last_session
    ),
    {_build_delistings_query(use_stkdelists, data_cutoff)}
    -- The last close anchors the terminal return. Require every intervening
    -- market session through that close and exclude the synthetic exit row.
    delisting_return_windows AS (
        SELECT permno, date, calendar_days_before_exit, action, reason, terminal_return, valuation_date,
            ROW_NUMBER() OVER (PARTITION BY permno, date ORDER BY last_session) AS exit_rank,
            {_compound_window("to_exit", "sessions_before_exit")} AS pre_exit_gross_return
        FROM (
            SELECT event.permno, daily.date, daily.session, event.last_session,
                event.last_session - daily.session AS sessions_before_exit,
                event.last_trade_date - daily.date AS calendar_days_before_exit,
                event.action, event.reason, event.terminal_return, event.valuation_date,
                CASE WHEN NOT daily.is_delisting_row THEN daily.daily_return END AS daily_return,
                CASE WHEN NOT daily.is_delisting_row THEN {_log_gross_return("daily.daily_return")}
                END AS log_gross_return
            FROM security_delistings AS event
            JOIN security_daily_returns AS daily ON daily.permno = event.permno
                AND daily.date > event.last_trade_date - {longest_horizon}
                AND daily.date <= event.last_trade_date
        ) AS before_exit
        WINDOW to_exit AS (PARTITION BY permno, last_session ORDER BY session
            ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING)
    ),
    security_forward_delistings AS (
        SELECT permno, date, calendar_days_before_exit, terminal_return, valuation_date, pre_exit_gross_return,
            CASE
                WHEN reason = 'BKPY' THEN 'bankruptcy'
                WHEN reason IN ({_OTHER_DISTRESS_REASONS}) THEN 'other_distress'
                WHEN action = 'MER' THEN 'merger'
                ELSE 'other_delisting'
            END AS event_type
        FROM delisting_return_windows
        WHERE exit_rank = 1
    ),
    market_forward_returns AS MATERIALIZED ({market_query}),
    security_forward_returns AS ({security_query})
    """


def _market_covers_horizon(days):
    return f"COALESCE(market.date + {days} <= market.last_market_date, FALSE)"


def _has_security_return(days):
    suffix = f"{days}d"
    return (
        f"(stock.gross_return_{suffix} IS NOT NULL "
        f"AND stock.session_count_{suffix} = market.session_count_{suffix})"
    )


def target_delisting_in_horizon(days):
    # If the horizon ends at the last trade, the closing price still supplies the return.
    return f"delisting.calendar_days_before_exit < {days}"


def previously_labeled(days):
    return (
        f"({_market_covers_horizon(days)} AND market.gross_return_{days}d IS NOT NULL "
        f"AND {_has_security_return(days)})"
    )


def target_outcome(days):
    suffix = f"{days}d"
    horizon_end = f"market.date + {days}"
    return f"""CASE
        WHEN NOT {_market_covers_horizon(days)} THEN 'insufficient_market_history'
        WHEN market.gross_return_{suffix} IS NULL THEN 'missing_market_return'
        WHEN {target_delisting_in_horizon(days)} THEN CASE
            WHEN delisting.pre_exit_gross_return IS NULL THEN 'missing_pre_delisting_return'
            WHEN delisting.terminal_return IS NOT NULL AND delisting.valuation_date <= {horizon_end}
                THEN 'observed_delisting'
            WHEN :unresolved_distress_return IS NOT NULL
                AND delisting.event_type IN ('bankruptcy', 'other_distress') THEN 'assumed_distress_return'
            WHEN delisting.terminal_return IS NOT NULL AND delisting.valuation_date > {horizon_end}
                THEN 'valuation_after_horizon'
            ELSE 'unresolved_delisting'
        END
        WHEN NOT {_has_security_return(days)} THEN 'missing_security_return'
        ELSE 'complete'
    END"""


def _labeled_stock_gross_return(days):
    suffix = f"{days}d"
    return f"""(CASE ({target_outcome(days)})
        WHEN 'complete' THEN stock.gross_return_{suffix}
        WHEN 'observed_delisting' THEN delisting.pre_exit_gross_return * (1 + delisting.terminal_return)
        WHEN 'assumed_distress_return' THEN delisting.pre_exit_gross_return * (1 + :unresolved_distress_return)
    END)"""


def target_return(days):
    return f"CAST({_labeled_stock_gross_return(days)} - market.gross_return_{days}d AS double precision)"


def raw_return(days):
    return f"CAST({_labeled_stock_gross_return(days)} - 1.0 AS double precision)"
