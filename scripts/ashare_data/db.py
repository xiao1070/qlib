from __future__ import annotations

import json
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from typing import Any, Iterable, Iterator, Sequence

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .config import Settings


SCHEMA_PATH = Path(__file__).resolve().parent / "sql" / "schema.sql"

DAILY_BAR_COLUMNS = (
    "symbol",
    "trade_date",
    "raw_open",
    "raw_high",
    "raw_low",
    "raw_close",
    "raw_preclose",
    "raw_volume",
    "raw_amount",
    "hfq_open",
    "hfq_high",
    "hfq_low",
    "hfq_close",
    "hfq_preclose",
    "hfq_ratio",
    "turnover_rate",
    "pct_chg",
    "trade_status",
    "is_st",
    "adjustment_flag",
    "source",
)

DAILY_VALUATION_COLUMNS = (
    "symbol",
    "trade_date",
    "pe_ttm",
    "pb_mrq",
    "ps_ttm",
    "pcf_ncf_ttm",
    "turnover_rate_f",
    "volume_ratio",
    "pe",
    "pb",
    "ps",
    "dv_ratio",
    "dv_ttm",
    "total_share",
    "float_share",
    "free_share",
    "total_mv",
    "circ_mv",
    "limit_status",
    "source",
)

DAILY_BAR_UPDATE_COLUMNS = DAILY_BAR_COLUMNS[2:]
DAILY_VALUATION_UPDATE_COLUMNS = DAILY_VALUATION_COLUMNS[2:]


def connect(settings: Settings) -> psycopg.Connection:
    return psycopg.connect(settings.database_url, row_factory=dict_row)


def apply_schema(settings: Settings) -> None:
    sql = SCHEMA_PATH.read_text(encoding="utf-8")
    with connect(settings) as conn:
        conn.execute(sql)


@contextmanager
def transaction(conn: psycopg.Connection) -> Iterator[psycopg.Cursor]:
    with conn.cursor() as cur:
        with conn.transaction():
            yield cur


def upsert_calendar(
    conn: psycopg.Connection,
    rows: Sequence[tuple[date, bool]],
    source: str = "tushare",
) -> int:
    if not rows:
        return 0
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO qlib.trading_calendar (trade_date, is_trading_day, source)
            VALUES (%s, %s, %s)
            ON CONFLICT (trade_date) DO UPDATE
            SET is_trading_day = EXCLUDED.is_trading_day,
                source = EXCLUDED.source,
                updated_at = now()
            """,
            [(trade_date, is_open, source) for trade_date, is_open in rows],
        )
    return len(rows)


def upsert_instruments(conn: psycopg.Connection, rows: Iterable[dict[str, Any]]) -> int:
    rows = list(rows)
    if not rows:
        return 0
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO qlib.instruments (
                symbol, code, exchange, name, security_type, status,
                ipo_date, out_date, is_active, source
            )
            VALUES (
                %(symbol)s, %(code)s, %(exchange)s, %(name)s,
                %(security_type)s, %(status)s, %(ipo_date)s,
                %(out_date)s, %(is_active)s, %(source)s
            )
            ON CONFLICT (symbol) DO UPDATE
            SET name = EXCLUDED.name,
                security_type = COALESCE(EXCLUDED.security_type, qlib.instruments.security_type),
                status = COALESCE(EXCLUDED.status, qlib.instruments.status),
                ipo_date = COALESCE(EXCLUDED.ipo_date, qlib.instruments.ipo_date),
                out_date = COALESCE(EXCLUDED.out_date, qlib.instruments.out_date),
                is_active = EXCLUDED.is_active,
                source = EXCLUDED.source,
                updated_at = now()
            """,
            rows,
        )
    return len(rows)


def start_run(
    conn: psycopg.Connection,
    run_type: str,
    start_date: date | None,
    end_date: date | None,
    data_dir: str | None = None,
    source: str = "tushare",
) -> int:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO qlib.sync_runs (
                run_type, source, start_date, end_date, status, data_dir
            )
            VALUES (%s, %s, %s, %s, 'running', %s)
            RETURNING run_id
            """,
            (run_type, source, start_date, end_date, data_dir),
        )
        return int(cur.fetchone()["run_id"])


def finish_run(
    conn: psycopg.Connection,
    run_id: int,
    status: str,
    symbols_total: int,
    symbols_ok: int,
    symbols_failed: int,
    rows_upserted: int,
    details: dict[str, Any] | None = None,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE qlib.sync_runs
            SET status = %s,
                symbols_total = %s,
                symbols_ok = %s,
                symbols_failed = %s,
                rows_upserted = %s,
                details = %s,
                finished_at = now()
            WHERE run_id = %s
            """,
            (
                status,
                symbols_total,
                symbols_ok,
                symbols_failed,
                rows_upserted,
                Jsonb(
                    details,
                    dumps=lambda value: json.dumps(
                        value, ensure_ascii=False, default=str
                    ),
                )
                if details is not None
                else None,
                run_id,
            ),
        )


def ensure_staging_tables(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TEMP TABLE IF NOT EXISTS stage_daily_bar
            (LIKE qlib.daily_bar INCLUDING DEFAULTS)
            ON COMMIT PRESERVE ROWS
            """
        )
        cur.execute(
            """
            CREATE TEMP TABLE IF NOT EXISTS stage_daily_valuation
            (LIKE qlib.daily_valuation INCLUDING DEFAULTS)
            ON COMMIT PRESERVE ROWS
            """
        )


def upsert_daily_data(
    conn: psycopg.Connection,
    bar_rows: Sequence[Sequence[Any]],
    valuation_rows: Sequence[Sequence[Any]],
) -> int:
    if not bar_rows:
        return 0
    ensure_staging_tables(conn)
    bar_cols = ", ".join(DAILY_BAR_COLUMNS)
    val_cols = ", ".join(DAILY_VALUATION_COLUMNS)
    bar_updates = ", ".join(f"{col} = EXCLUDED.{col}" for col in DAILY_BAR_UPDATE_COLUMNS)
    val_updates = ", ".join(f"{col} = EXCLUDED.{col}" for col in DAILY_VALUATION_UPDATE_COLUMNS)

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("TRUNCATE stage_daily_bar")
            with cur.copy(f"COPY stage_daily_bar ({bar_cols}) FROM STDIN") as copy:
                for row in bar_rows:
                    copy.write_row(tuple(row))
            cur.execute(
                f"""
                INSERT INTO qlib.daily_bar ({bar_cols})
                SELECT {bar_cols} FROM stage_daily_bar
                ON CONFLICT (symbol, trade_date) DO UPDATE
                SET {bar_updates},
                    updated_at = now()
                """
            )

            if valuation_rows:
                cur.execute("TRUNCATE stage_daily_valuation")
                with cur.copy(f"COPY stage_daily_valuation ({val_cols}) FROM STDIN") as copy:
                    for row in valuation_rows:
                        copy.write_row(tuple(row))
                cur.execute(
                    f"""
                    INSERT INTO qlib.daily_valuation ({val_cols})
                    SELECT {val_cols} FROM stage_daily_valuation
                    ON CONFLICT (symbol, trade_date) DO UPDATE
                    SET {val_updates},
                        updated_at = now()
                    """
                )
    return len(bar_rows)


def update_sync_success(
    conn: psycopg.Connection,
    symbol: str,
    last_trade_date: date | None,
    base_hfq_close: float | None,
    rows_ingested: int,
    source: str = "tushare",
    base_date: date | None = None,
    reset_base: bool = False,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO qlib.instrument_sync_state (
                symbol, last_trade_date, base_hfq_close,
                last_success_at, last_error, rows_ingested,
                data_source, base_date
            )
            VALUES (%s, %s, %s, now(), NULL, %s, %s, %s)
            ON CONFLICT (symbol) DO UPDATE
            SET last_trade_date = GREATEST(
                    qlib.instrument_sync_state.last_trade_date,
                    EXCLUDED.last_trade_date
                ),
                base_hfq_close = CASE
                    WHEN %s THEN EXCLUDED.base_hfq_close
                    ELSE COALESCE(
                        qlib.instrument_sync_state.base_hfq_close,
                        EXCLUDED.base_hfq_close
                    )
                END,
                base_date = CASE
                    WHEN %s THEN EXCLUDED.base_date
                    ELSE COALESCE(qlib.instrument_sync_state.base_date, EXCLUDED.base_date)
                END,
                last_success_at = now(),
                last_error = NULL,
                rows_ingested = qlib.instrument_sync_state.rows_ingested
                    + EXCLUDED.rows_ingested,
                data_source = EXCLUDED.data_source,
                updated_at = now()
            """,
            (
                symbol,
                last_trade_date,
                base_hfq_close,
                rows_ingested,
                source,
                base_date,
                reset_base,
                reset_base,
            ),
        )


def update_sync_error(
    conn: psycopg.Connection,
    symbol: str,
    error: str,
    source: str = "tushare",
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO qlib.instrument_sync_state (symbol, last_error, data_source)
            VALUES (%s, %s, %s)
            ON CONFLICT (symbol) DO UPDATE
            SET last_error = EXCLUDED.last_error,
                data_source = EXCLUDED.data_source,
                updated_at = now()
            """,
            (symbol, error[:4000], source),
        )


def get_sync_states(conn: psycopg.Connection, symbols: Sequence[str] | None = None) -> dict[str, dict]:
    sql = """
        SELECT symbol, last_trade_date, base_hfq_close, qlib_last_date,
               data_source, base_date
        FROM qlib.instrument_sync_state
    """
    params: Sequence[Any] = ()
    if symbols:
        sql += " WHERE symbol = ANY(%s)"
        params = (list(symbols),)
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return {row["symbol"]: row for row in cur.fetchall()}


def set_qlib_last_dates(conn: psycopg.Connection, rows: Sequence[tuple[date, str]]) -> None:
    if not rows:
        return
    with conn.cursor() as cur:
        cur.executemany(
            """
            UPDATE qlib.instrument_sync_state
            SET qlib_last_date = %s, updated_at = now()
            WHERE symbol = %s
            """,
            rows,
        )


def set_ingest_watermark(
    conn: psycopg.Connection,
    dataset: str,
    last_trade_date: date,
    source: str = "tushare",
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO qlib.ingest_watermark (dataset, last_trade_date, source)
            VALUES (%s, %s, %s)
            ON CONFLICT (dataset) DO UPDATE
            SET last_trade_date = GREATEST(
                    qlib.ingest_watermark.last_trade_date,
                    EXCLUDED.last_trade_date
                ),
                source = EXCLUDED.source,
                updated_at = now()
            """,
            (dataset, last_trade_date, source),
        )


def get_ingest_watermark(conn: psycopg.Connection, dataset: str) -> date | None:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT last_trade_date FROM qlib.ingest_watermark WHERE dataset = %s",
            (dataset,),
        )
        row = cur.fetchone()
        return row["last_trade_date"] if row else None


def mark_running_runs_interrupted(conn: psycopg.Connection, source: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE qlib.sync_runs
            SET status = 'interrupted',
                finished_at = COALESCE(finished_at, now())
            WHERE status = 'running' AND source = %s
            """,
            (source,),
        )


def rebuild_sync_states_from_bars(
    conn: psycopg.Connection,
    source: str = "tushare",
    symbols: Sequence[str] | None = None,
    reset_qlib_last_date: bool = False,
) -> int:
    symbol_filter = ""
    params: dict[str, Any] = {"source": source, "reset": reset_qlib_last_date}
    if symbols:
        symbol_filter = " AND b.symbol = ANY(%(symbols)s)"
        params["symbols"] = list(symbols)
    with conn.cursor() as cur:
        cur.execute(
            f"""
            WITH firsts AS (
                SELECT DISTINCT ON (b.symbol)
                    b.symbol,
                    b.trade_date AS base_date,
                    b.hfq_close AS base_hfq_close
                FROM qlib.daily_bar b
                WHERE b.source = %(source)s
                  AND b.hfq_close IS NOT NULL
                  AND b.hfq_close > 0
                  {symbol_filter}
                ORDER BY b.symbol, b.trade_date
            ),
            stats AS (
                SELECT b.symbol, max(b.trade_date) AS last_trade_date, count(*) AS rows_ingested
                FROM qlib.daily_bar b
                WHERE b.source = %(source)s
                  {symbol_filter}
                GROUP BY b.symbol
            )
            INSERT INTO qlib.instrument_sync_state (
                symbol, last_trade_date, base_hfq_close, qlib_last_date,
                last_success_at, last_error, rows_ingested, data_source, base_date
            )
            SELECT s.symbol, s.last_trade_date, f.base_hfq_close, NULL,
                   now(), NULL, s.rows_ingested, %(source)s, f.base_date
            FROM stats s
            JOIN firsts f ON f.symbol = s.symbol
            ON CONFLICT (symbol) DO UPDATE
            SET last_trade_date = EXCLUDED.last_trade_date,
                base_hfq_close = EXCLUDED.base_hfq_close,
                qlib_last_date = CASE
                    WHEN %(reset)s THEN NULL
                    ELSE qlib.instrument_sync_state.qlib_last_date
                END,
                last_success_at = now(),
                last_error = NULL,
                rows_ingested = EXCLUDED.rows_ingested,
                data_source = EXCLUDED.data_source,
                base_date = EXCLUDED.base_date,
                updated_at = now()
            """,
            params,
        )
        return cur.rowcount


def fetch_symbol_rows(
    conn: psycopg.Connection,
    symbol: str,
    start_date: date | None = None,
    end_date: date | None = None,
):
    sql = """
        SELECT b.*,
               v.pe_ttm, v.pb_mrq, v.ps_ttm, v.pcf_ncf_ttm,
               v.turnover_rate_f, v.volume_ratio, v.pe, v.pb, v.ps,
               v.dv_ratio, v.dv_ttm, v.total_share, v.float_share,
               v.free_share, v.total_mv, v.circ_mv, v.limit_status
        FROM qlib.daily_bar b
        LEFT JOIN qlib.daily_valuation v
          ON v.symbol = b.symbol AND v.trade_date = b.trade_date
        WHERE b.symbol = %s
    """
    params: list[Any] = [symbol]
    if start_date is not None:
        sql += " AND b.trade_date >= %s"
        params.append(start_date)
    if end_date is not None:
        sql += " AND b.trade_date <= %s"
        params.append(end_date)
    sql += " ORDER BY b.trade_date"
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def fetch_rows_for_date(conn, trade_date: date):
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT b.*,
                   v.pe_ttm, v.pb_mrq, v.ps_ttm, v.pcf_ncf_ttm,
                   v.turnover_rate_f, v.volume_ratio, v.pe, v.pb, v.ps,
                   v.dv_ratio, v.dv_ttm, v.total_share, v.float_share,
                   v.free_share, v.total_mv, v.circ_mv, v.limit_status
            FROM qlib.daily_bar b
            LEFT JOIN qlib.daily_valuation v
              ON v.symbol = b.symbol AND v.trade_date = b.trade_date
            WHERE b.trade_date = %s
            ORDER BY b.symbol
            """,
            (trade_date,),
        )
        return cur.fetchall()


def database_status(conn: psycopg.Connection) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                (SELECT count(*) FROM qlib.instruments) AS instruments,
                (SELECT count(*) FROM qlib.daily_bar) AS daily_bars,
                (SELECT count(*) FROM qlib.daily_valuation) AS valuations,
                (SELECT max(trade_date) FROM qlib.daily_bar) AS latest_trade_date,
                (SELECT count(*) FROM qlib.instrument_sync_state WHERE last_error IS NOT NULL)
                    AS symbols_with_errors,
                (SELECT count(*) FROM qlib.daily_bar WHERE source = 'tushare')
                    AS tushare_daily_bars,
                (SELECT last_trade_date FROM qlib.ingest_watermark
                    WHERE dataset = 'full:tushare') AS full_watermark,
                (SELECT last_trade_date FROM qlib.ingest_watermark
                    WHERE dataset = 'incremental:tushare') AS incremental_watermark,
                (SELECT count(*) FROM qlib.factor_observation) AS factor_observations,
                (SELECT count(DISTINCT dataset) FROM qlib.factor_observation)
                    AS factor_datasets,
                (SELECT count(*) FROM qlib.factor_observation
                    WHERE dataset = 'namechange') AS namechange_rows,
                (SELECT last_trade_date FROM qlib.ingest_watermark
                    WHERE dataset = 'factors-daily:tushare') AS factor_daily_watermark,
                (SELECT last_trade_date FROM qlib.ingest_watermark
                    WHERE dataset = 'factors-company:tushare') AS factor_company_watermark,
                (SELECT last_trade_date FROM qlib.ingest_watermark
                    WHERE dataset = 'factors-index:tushare') AS factor_index_watermark
            """
        )
        return dict(cur.fetchone())


def dumps_error(details: dict[str, Any]) -> str:
    return json.dumps(details, ensure_ascii=False, default=str)
