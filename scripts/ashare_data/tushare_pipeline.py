from __future__ import annotations

from datetime import date, datetime, time as datetime_time, timedelta
from typing import Any, Iterable, Sequence

import fire
import pandas as pd
from loguru import logger

from .config import Settings, is_a_share_symbol, parse_symbols, split_symbol
from .db import (
    apply_schema,
    connect,
    database_status,
    finish_run,
    get_ingest_watermark,
    get_sync_states,
    mark_running_runs_interrupted,
    rebuild_sync_states_from_bars,
    set_ingest_watermark,
    set_qlib_last_dates,
    start_run,
    upsert_calendar,
    upsert_daily_data,
    upsert_instruments,
)
from .factor_data import (
    disclosed_symbols,
    fetch_company_factor_frames,
    fetch_daily_factor_frames,
    fetch_index_factor_frames,
    fetch_namechange_frame,
    upsert_factor_frames,
)
from .index_export import export_index_qlib
from .qlib_export import (
    EXPORT_COLUMNS,
    VALUATION_REPAIR_COLUMNS,
    export_qlib,
    repair_qlib_date,
)
from .tushare_client import TushareClient
from .tushare_transform import (
    build_daily_rows,
    filter_a_share_rows,
    qlib_symbol_to_ts_code,
    ts_code_to_qlib_symbol,
)


DEFAULT_START_DATE = date(1990, 12, 19)
DEFAULT_FACTOR_START_DATE = date(2010, 1, 1)
SOURCE = "tushare"
FACTOR_DAILY_WATERMARK = "factors-daily:tushare"
FACTOR_COMPANY_WATERMARK = "factors-company:tushare"
FACTOR_INDEX_WATERMARK = "factors-index:tushare"
DAILY_INCREMENTAL_LOOKBACK_DAYS = 5


def _parse_date(value: str | date | None, default: date | None = None) -> date | None:
    if value is None:
        return default
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    cleaned = str(value).strip().replace("/", "-")
    if len(cleaned) == 8 and cleaned.isdigit():
        cleaned = f"{cleaned[:4]}-{cleaned[4:6]}-{cleaned[6:]}"
    return date.fromisoformat(cleaned)


def _parse_markets(value: str | Sequence[str]) -> tuple[str, ...]:
    values = [value] if isinstance(value, str) else value
    markets = []
    for raw_value in values:
        markets.extend(item.strip().lower() for item in str(raw_value).split(",") if item.strip())
    return tuple(dict.fromkeys(markets))


def _tushare_date(value: date) -> str:
    return value.strftime("%Y%m%d")


def _date_chunks(start: date, end: date, years: int = 1) -> Iterable[tuple[date, date]]:
    current = start
    while current <= end:
        chunk_end = min(date(current.year + years - 1, 12, 31), end)
        yield current, chunk_end
        current = chunk_end + timedelta(days=1)


def _as_date(value: Any) -> date | None:
    if value is None or value == "" or pd.isna(value):
        return None
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    return pd.Timestamp(str(value)).date()


def _filter_unpublished_current_day(
    open_dates: Sequence[date],
    now: datetime | None = None,
) -> list[date]:
    dates = list(open_dates)
    now = now or datetime.now()
    if (
        dates
        and dates[-1] == now.date()
        and now.time() < datetime_time(16, 30)
    ):
        dates.pop()
    return dates


def _select_daily_lookback_start(
    trade_dates: Sequence[date],
    watermark: date,
    lookback_days: int,
) -> date:
    candidates = sorted(item for item in trade_dates if item <= watermark)
    if not candidates or lookback_days <= 0:
        return watermark + timedelta(days=1)
    return candidates[-min(lookback_days, len(candidates))]


class TusharePipeline:
    """Tushare Pro date-batched A-share pipeline with resumable PostgreSQL ingestion."""

    def __init__(self):
        self._missing_factor_years: set[tuple[str, int]] = set()
        self._factor_available_from: dict[str, date] = {}
        self._skipped_factor_codes_logged: set[str] = set()

    def init_db(self) -> None:
        settings = Settings.from_env()
        apply_schema(settings)
        logger.info("PostgreSQL schema qlib is ready")

    def full(
        self,
        start_date: str = DEFAULT_START_DATE.isoformat(),
        end_date: str | None = None,
        markets: str = "sh,sz,bj",
        include_basic: bool = True,
        resume: bool = True,
        skip_export: bool = False,
        max_workers: int = 8,
        rpm: int | None = None,
        limit_dates: int | None = None,
        skip_factors: bool = False,
        factor_start_date: str = DEFAULT_FACTOR_START_DATE.isoformat(),
    ) -> None:
        self._run_full(
            start_date=start_date,
            end_date=end_date,
            markets=markets,
            include_basic=include_basic,
            resume=resume,
            skip_export=skip_export,
            max_workers=max_workers,
            rpm=rpm,
            limit_dates=limit_dates,
        )
        if not skip_factors and limit_dates is None:
            self.factors(
                mode="full",
                start_date=factor_start_date,
                end_date=end_date,
                rpm=rpm,
                export_index=not skip_export,
            )

    def incremental(
        self,
        end_date: str | None = None,
        markets: str = "sh,sz,bj",
        include_basic: bool = True,
        skip_export: bool = False,
        max_workers: int = 8,
        rpm: int | None = None,
        limit_dates: int | None = None,
        skip_factors: bool = False,
    ) -> None:
        self._run_incremental(
            end_date=end_date,
            markets=markets,
            include_basic=include_basic,
            skip_export=skip_export,
            max_workers=max_workers,
            rpm=rpm,
            limit_dates=limit_dates,
        )
        if not skip_factors and limit_dates is None:
            self.factors(
                mode="incremental",
                end_date=end_date,
                rpm=rpm,
                export_index=not skip_export,
            )

    def factors(
        self,
        mode: str = "incremental",
        start_date: str | None = None,
        end_date: str | None = None,
        symbols: str | None = None,
        rpm: int | None = None,
        limit_dates: int | None = None,
        export_index: bool = True,
    ) -> None:
        requested_start = _parse_date(start_date)
        requested_end = _parse_date(end_date, date.today())
        selected_symbols = parse_symbols(symbols) if symbols else None
        self._run_factors(
            mode=mode,
            start_date=requested_start,
            end_date=requested_end,
            symbols=selected_symbols,
            rpm=rpm,
            limit_dates=limit_dates,
            export_index=export_index,
        )

    def namechange(self, rpm: int | None = None) -> None:
        settings = Settings.from_env()
        apply_schema(settings)
        client = self._client(settings, rpm)
        conn = connect(settings)
        run_id: int | None = None
        try:
            run_id = start_run(
                conn,
                run_type="namechange",
                start_date=DEFAULT_START_DATE,
                end_date=date.today(),
                source=SOURCE,
            )
            conn.commit()
            rows = self._refresh_namechange(client, conn)
            finish_run(
                conn,
                run_id=run_id,
                status="completed",
                symbols_total=0,
                symbols_ok=0,
                symbols_failed=0,
                rows_upserted=rows,
                details={"source": SOURCE},
            )
            conn.commit()
        except Exception:
            if run_id is not None:
                try:
                    finish_run(
                        conn,
                        run_id=run_id,
                        status="failed",
                        symbols_total=0,
                        symbols_ok=0,
                        symbols_failed=1,
                        rows_upserted=0,
                        details={"source": SOURCE},
                    )
                    conn.commit()
                except Exception:
                    conn.rollback()
            raise
        finally:
            client.close()
            conn.close()

    def export(
        self,
        mode: str = "update",
        max_workers: int = 8,
        keep_export: bool = False,
    ) -> None:
        settings = Settings.from_env()
        apply_schema(settings)
        with connect(settings) as conn:
            qlib_ready = (settings.qlib_data_dir / "instruments" / "all.txt").exists()
            effective_mode = mode if qlib_ready else "all"
            symbols = self._export_candidates(conn, effective_mode)
            if not symbols:
                logger.info("No symbols require Qlib export")
                exported = export_qlib(
                    conn=conn,
                    symbols=[],
                    sync_states={},
                    data_dir=settings.qlib_data_dir,
                    export_dir=settings.export_dir,
                    mode=effective_mode,
                    max_workers=max_workers,
                    keep_export=keep_export,
                )
            else:
                states = get_sync_states(conn, symbols)
                exported = export_qlib(
                    conn=conn,
                    symbols=symbols,
                    sync_states=states,
                    data_dir=settings.qlib_data_dir,
                    export_dir=settings.export_dir,
                    mode=effective_mode,
                    max_workers=max_workers,
                    keep_export=keep_export,
                )
            set_qlib_last_dates(conn, [(value, key) for key, value in exported.items()])
            conn.commit()
            logger.info("Qlib data exported to {}", settings.qlib_data_dir)

    def repair_date(self, trade_date: str) -> None:
        target = _parse_date(trade_date)
        settings = Settings.from_env()
        apply_schema(settings)
        with connect(settings) as conn:
            symbols = self._date_symbols(conn, target)
            states = get_sync_states(conn, symbols)
            bases = {
                symbol: state["base_hfq_close"]
                for symbol, state in states.items()
                if state.get("base_hfq_close")
            }
            count = repair_qlib_date(
                  conn,
                  settings.qlib_data_dir,
                  target,
                  bases,
                  fields=VALUATION_REPAIR_COLUMNS,
            )
            conn.commit()
            logger.info("Repaired Qlib bins for {} symbols on {}", count, target)

    def status(self) -> None:
        settings = Settings.from_env()
        apply_schema(settings)
        with connect(settings) as conn:
            status = database_status(conn)
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT run_id, run_type, source, status, symbols_total,
                           symbols_ok, symbols_failed, rows_upserted,
                           started_at, finished_at
                    FROM qlib.sync_runs
                    ORDER BY run_id DESC
                    LIMIT 5
                    """
                )
                recent = cur.fetchall()
        print(f"database             : {settings.database_url.split('@')[-1]}")
        print(f"qlib_data_dir        : {settings.qlib_data_dir}")
        print(f"instruments          : {status['instruments']:,}")
        print(f"daily bars           : {status['daily_bars']:,}")
        print(f"Tushare daily bars   : {status['tushare_daily_bars']:,}")
        print(f"valuations           : {status['valuations']:,}")
        print(f"daily latest date    : {status['latest_trade_date']}")
        print(f"full watermark       : {status['full_watermark']}")
        print(f"incremental watermark: {status['incremental_watermark']}")
        print(f"factor observations  : {status['factor_observations']:,}")
        print(f"factor datasets      : {status['factor_datasets']:,}")
        print(f"namechange rows      : {status['namechange_rows']:,}")
        print(f"factor daily waterm. : {status['factor_daily_watermark']}")
        print(f"factor company waterm: {status['factor_company_watermark']}")
        print(f"factor index waterm. : {status['factor_index_watermark']}")
        print(f"error symbols        : {status['symbols_with_errors']:,}")
        if recent:
            print("recent runs:")
            for row in recent:
                print(
                    "  "
                    f"#{row['run_id']} {row['run_type']}/{row['source']} {row['status']} "
                    f"ok={row['symbols_ok']} failed={row['symbols_failed']} "
                    f"rows={row['rows_upserted']}"
                )

    def _client(self, settings: Settings, rpm: int | None) -> TushareClient:
        if not settings.tushare_token:
            raise RuntimeError(
                "TUSHARE_TOKEN is missing. Add it to D:\\stock\\qlib\\.env before running."
            )
        return TushareClient(
            token=settings.tushare_token,
            api_url=settings.tushare_api_url,
            requests_per_minute=rpm or settings.tushare_rpm,
        )

    def _run_full(
        self,
        start_date: str,
        end_date: str | None,
        markets: str,
        include_basic: bool,
        resume: bool,
        skip_export: bool,
        max_workers: int,
        rpm: int | None,
        limit_dates: int | None,
    ) -> None:
        settings = Settings.from_env()
        apply_schema(settings)
        requested_start = _parse_date(start_date, DEFAULT_START_DATE)
        requested_end = _parse_date(end_date, date.today())
        market_tuple = _parse_markets(markets)
        client = self._client(settings, rpm)
        conn = connect(settings)
        run_id: int | None = None
        try:
            mark_running_runs_interrupted(conn, SOURCE)
            conn.commit()
            logger.info(
                "Starting Tushare full sync from {} to {}",
                requested_start,
                requested_end,
            )
            trade_end = self._refresh_calendar(client, conn, requested_start, requested_end)
            known_symbols = self._refresh_instruments(client, conn, market_tuple)
            namechange_rows = self._refresh_namechange(client, conn)
            run_id = start_run(
                conn,
                run_type="full",
                start_date=requested_start,
                end_date=trade_end,
                data_dir=str(settings.qlib_data_dir),
                source=SOURCE,
            )
            conn.commit()

            open_dates = self._open_dates(conn, requested_start, trade_end)
            watermark = get_ingest_watermark(conn, "full:tushare")
            if resume and watermark:
                open_dates = [value for value in open_dates if value > watermark]
            if limit_dates is not None:
                open_dates = open_dates[: int(limit_dates)]
            filtered_dates = _filter_unpublished_current_day(open_dates)
            if len(filtered_dates) != len(open_dates):
                logger.info(
                    "Excluding today's not-yet-published daily data from this run"
                )
            open_dates = filtered_dates
            if not open_dates:
                logger.info("Tushare full watermark is already at {}", watermark)

            total_rows = 0
            last_processed: date | None = None
            for index, trade_date in enumerate(open_dates, start=1):
                daily, factor, basic = self._date_frames(
                    client, trade_date, include_basic=include_basic
                )
                if daily.empty:
                    raise RuntimeError(
                        f"Tushare returned no daily rows for open date {trade_date}"
                    )
                bar_rows, valuation_rows, symbols = build_daily_rows(
                    daily,
                    factor,
                    basic,
                    markets=market_tuple,
                )
                bar_rows, valuation_rows = self._filter_known_rows(
                    bar_rows, valuation_rows, known_symbols
                )
                rows = upsert_daily_data(conn, bar_rows, valuation_rows)
                if limit_dates is None:
                    set_ingest_watermark(
                        conn, "full:tushare", trade_date, source=SOURCE
                    )
                conn.commit()
                total_rows += rows
                last_processed = trade_date
                if index % 20 == 0 or index == len(open_dates):
                    logger.info(
                        "Full progress {}/{} dates, current={}, rows={}",
                        index,
                        len(open_dates),
                        trade_date,
                        total_rows,
                    )

            state_count = rebuild_sync_states_from_bars(
                conn, source=SOURCE, reset_qlib_last_date=True
            )
            if limit_dates is None:
                incremental_watermark = (
                    last_processed
                    or get_ingest_watermark(conn, "full:tushare")
                    or trade_end
                )
                set_ingest_watermark(
                    conn, "incremental:tushare", incremental_watermark, source=SOURCE
                )
            conn.commit()

            exported: dict[str, date] = {}
            if not skip_export:
                symbols_to_export = self._export_candidates(conn, "all")
                states = get_sync_states(conn, symbols_to_export)
                exported = export_qlib(
                    conn=conn,
                    symbols=symbols_to_export,
                    sync_states=states,
                    data_dir=settings.qlib_data_dir,
                    export_dir=settings.export_dir,
                    mode="all",
                    max_workers=max_workers,
                )
                set_qlib_last_dates(conn, [(value, key) for key, value in exported.items()])
                conn.commit()

            finish_run(
                conn,
                run_id=run_id,
                status="completed",
                symbols_total=state_count,
                symbols_ok=state_count,
                symbols_failed=0,
                rows_upserted=total_rows,
                details={
                    "source": SOURCE,
                    "full_watermark": get_ingest_watermark(conn, "full:tushare"),
                    "exported_symbols": len(exported),
                    "namechange_rows": namechange_rows,
                },
            )
            conn.commit()
            logger.info(
                "Tushare full completed: {} rows, {} symbols, Qlib={}",
                total_rows,
                state_count,
                settings.qlib_data_dir,
            )
        except Exception:
            if run_id is not None:
                try:
                    finish_run(
                        conn,
                        run_id=run_id,
                        status="failed",
                        symbols_total=0,
                        symbols_ok=0,
                        symbols_failed=1,
                        rows_upserted=0,
                        details={"source": SOURCE},
                    )
                    conn.commit()
                except Exception:
                    conn.rollback()
            raise
        finally:
            client.close()
            conn.close()

    def _run_incremental(
        self,
        end_date: str | None,
        markets: str,
        include_basic: bool,
        skip_export: bool,
        max_workers: int,
        rpm: int | None,
        limit_dates: int | None,
    ) -> None:
        settings = Settings.from_env()
        apply_schema(settings)
        requested_end = _parse_date(end_date, date.today())
        market_tuple = _parse_markets(markets)
        client = self._client(settings, rpm)
        conn = connect(settings)
        run_id: int | None = None
        try:
            mark_running_runs_interrupted(conn, SOURCE)
            conn.commit()
            watermark = get_ingest_watermark(conn, "incremental:tushare")
            if watermark is None:
                watermark = get_ingest_watermark(conn, "full:tushare")
            if watermark is None:
                raise RuntimeError(
                    "No Tushare watermark exists. Run the full sync before incremental."
                )

            calendar_start = max(DEFAULT_START_DATE, watermark - timedelta(days=14))
            trade_end = self._refresh_calendar(client, conn, calendar_start, requested_end)
            known_symbols = self._refresh_instruments(client, conn, market_tuple)
            namechange_rows = self._refresh_namechange(client, conn)
            if limit_dates is None:
                daily_fetch_start = self._daily_lookback_start(
                    conn,
                    watermark,
                    DAILY_INCREMENTAL_LOOKBACK_DAYS,
                )
                logger.info(
                    "Incremental daily data will recheck the last {} trading days from {}",
                    DAILY_INCREMENTAL_LOOKBACK_DAYS,
                    daily_fetch_start,
                )
            else:
                daily_fetch_start = watermark + timedelta(days=1)
            run_id = start_run(
                conn,
                run_type="incremental",
                start_date=daily_fetch_start,
                end_date=trade_end,
                data_dir=str(settings.qlib_data_dir),
                source=SOURCE,
            )
            conn.commit()

            affected_symbols: set[str] = set()
            new_symbols = self._new_symbols(conn)
            if new_symbols:
                logger.info("Backfilling {} new Tushare instruments", len(new_symbols))
            for index, symbol in enumerate(new_symbols, start=1):
                rows, symbol_values = self._backfill_symbol(
                    client,
                    conn,
                    symbol,
                    trade_end,
                    market_tuple,
                )
                affected_symbols.update(symbol_values)
                if index % 50 == 0 or index == len(new_symbols):
                    logger.info(
                        "New-symbol backfill {}/{}, rows={}",
                        index,
                        len(new_symbols),
                        rows,
                    )

            open_dates = self._open_dates(
                conn, daily_fetch_start, trade_end
            )
            if limit_dates is not None:
                open_dates = open_dates[: int(limit_dates)]
            filtered_dates = _filter_unpublished_current_day(open_dates)
            if len(filtered_dates) != len(open_dates):
                logger.info(
                    "Excluding today's not-yet-published daily data from this run"
                )
            open_dates = filtered_dates
            backfilled_dates: set[date] = set()
            total_rows = 0
            for index, trade_date in enumerate(open_dates, start=1):
                daily, factor, basic = self._date_frames(
                    client, trade_date, include_basic=include_basic
                )
                if daily.empty:
                    if trade_date == date.today():
                        logger.warning(
                            "Tushare daily data for {} is not published yet; "
                            "stopping without advancing watermark",
                            trade_date,
                        )
                        break
                    raise RuntimeError(
                        f"Tushare returned no daily rows for open date {trade_date}"
                    )
                bar_rows, valuation_rows, symbols = build_daily_rows(
                    daily,
                    factor,
                    basic,
                    markets=market_tuple,
                )
                bar_rows, valuation_rows = self._filter_known_rows(
                    bar_rows, valuation_rows, known_symbols
                )
                if trade_date <= watermark:
                    existing_symbols = set(self._date_symbols(conn, trade_date))
                    row_symbols = {str(row[0]) for row in bar_rows}
                    missing_symbols = row_symbols - existing_symbols
                    if missing_symbols:
                        backfilled_dates.add(trade_date)
                        affected_symbols.update(missing_symbols)
                else:
                    affected_symbols.update(symbols)
                rows = upsert_daily_data(conn, bar_rows, valuation_rows)
                set_ingest_watermark(conn, "incremental:tushare", trade_date, source=SOURCE)
                conn.commit()
                total_rows += rows
                if index % 5 == 0 or index == len(open_dates):
                    logger.info(
                        "Incremental progress {}/{} dates, current={}, rows={}",
                        index,
                        len(open_dates),
                        trade_date,
                        total_rows,
                    )

            state_count = 0
            affected_symbols.update(self._stale_state_symbols(conn))
            if affected_symbols:
                state_count = rebuild_sync_states_from_bars(
                    conn,
                    source=SOURCE,
                    symbols=sorted(affected_symbols),
                    reset_qlib_last_date=False,
                )
            conn.commit()
            exported: dict[str, date] = {}
            if not skip_export:
                qlib_ready = (
                    settings.qlib_data_dir / "instruments" / "all.txt"
                ).exists()
                export_mode = "update" if qlib_ready else "all"
                symbols_to_export = self._export_candidates(conn, export_mode)
                states = get_sync_states(conn, symbols_to_export)
                exported = export_qlib(
                    conn=conn,
                    symbols=symbols_to_export,
                    sync_states=states,
                    data_dir=settings.qlib_data_dir,
                    export_dir=settings.export_dir,
                    mode=export_mode,
                    max_workers=max_workers,
                )
                set_qlib_last_dates(conn, [(value, key) for key, value in exported.items()])
                conn.commit()

            if backfilled_dates and not skip_export:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT symbol, base_hfq_close
                        FROM qlib.instrument_sync_state
                        WHERE data_source = %s
                          AND base_hfq_close IS NOT NULL
                        """,
                        (SOURCE,),
                    )
                    bases = {
                        row["symbol"]: float(row["base_hfq_close"])
                        for row in cur.fetchall()
                    }
                for trade_date in sorted(backfilled_dates):
                    repaired = repair_qlib_date(
                        conn,
                        settings.qlib_data_dir,
                        trade_date,
                        bases,
                        fields=EXPORT_COLUMNS[1:],
                    )
                    logger.info(
                        "Repaired Qlib bins for {} symbols on backfilled date {}",
                        repaired,
                        trade_date,
                    )

            finish_run(
                conn,
                run_id=run_id,
                status="completed",
                symbols_total=state_count,
                symbols_ok=state_count,
                symbols_failed=0,
                rows_upserted=total_rows,
                details={
                    "source": SOURCE,
                    "incremental_watermark": get_ingest_watermark(
                        conn, "incremental:tushare"
                    ),
                    "exported_symbols": len(exported),
                    "namechange_rows": namechange_rows,
                },
            )
            conn.commit()
            logger.info(
                "Tushare incremental completed: {} rows, {} changed symbols",
                total_rows,
                state_count,
            )
        except Exception:
            if run_id is not None:
                try:
                    finish_run(
                        conn,
                        run_id=run_id,
                        status="failed",
                        symbols_total=0,
                        symbols_ok=0,
                        symbols_failed=1,
                        rows_upserted=0,
                        details={"source": SOURCE},
                    )
                    conn.commit()
                except Exception:
                    conn.rollback()
            raise
        finally:
            client.close()
            conn.close()

    def _run_factors(
        self,
        mode: str,
        start_date: date | None,
        end_date: date,
        symbols: Sequence[str] | None,
        rpm: int | None,
        limit_dates: int | None,
        export_index: bool,
    ) -> None:
        settings = Settings.from_env()
        apply_schema(settings)
        normalized_mode = mode.lower().strip()
        aliases = {"all": "full", "update": "incremental"}
        normalized_mode = aliases.get(normalized_mode, normalized_mode)
        valid_modes = {"full", "incremental", "daily", "company", "index"}
        if normalized_mode not in valid_modes:
            raise ValueError(
                f"Unsupported factor mode {mode!r}; choose from {sorted(valid_modes)}"
            )

        client = self._client(settings, rpm)
        conn = connect(settings)
        run_id: int | None = None
        try:
            run_id = start_run(
                conn,
                run_type=f"factors-{normalized_mode}",
                start_date=start_date,
                end_date=end_date,
                source=SOURCE,
            )
            conn.commit()
            total_rows = 0
            details: dict[str, Any] = {
                "source": SOURCE,
                "mode": normalized_mode,
            }

            if normalized_mode in {"full", "incremental", "daily"}:
                total_rows += self._update_daily_factors(
                    client,
                    conn,
                    mode=normalized_mode,
                    start_date=start_date,
                    end_date=end_date,
                    limit_dates=limit_dates,
                )
            if normalized_mode in {"full", "incremental", "company"}:
                company_rows = self._update_company_factors(
                    client,
                    conn,
                    mode=normalized_mode,
                    start_date=start_date,
                    end_date=end_date,
                    symbols=symbols,
                )
                total_rows += company_rows
                details["company_rows"] = company_rows
            if normalized_mode in {"full", "incremental", "index"}:
                index_rows = self._update_index_factors(
                    client,
                    conn,
                    mode=normalized_mode,
                    start_date=start_date,
                    end_date=end_date,
                )
                total_rows += index_rows
                details["index_rows"] = index_rows

            details.update(
                {
                    "daily_watermark": get_ingest_watermark(
                        conn, FACTOR_DAILY_WATERMARK
                    ),
                    "company_watermark": get_ingest_watermark(
                        conn, FACTOR_COMPANY_WATERMARK
                    ),
                    "index_watermark": get_ingest_watermark(
                        conn, FACTOR_INDEX_WATERMARK
                    ),
                }
            )
            if export_index and normalized_mode in {"full", "incremental", "index"}:
                index_export = export_index_qlib(conn, settings.qlib_data_dir)
                details["index_qlib_export"] = index_export
            finish_run(
                conn,
                run_id=run_id,
                status="completed",
                symbols_total=len(symbols) if symbols else 0,
                symbols_ok=len(symbols) if symbols else 0,
                symbols_failed=0,
                rows_upserted=total_rows,
                details=details,
            )
            conn.commit()
            logger.info(
                "Tushare factor update {} completed: {} observations",
                normalized_mode,
                total_rows,
            )
        except Exception:
            if run_id is not None:
                try:
                    finish_run(
                        conn,
                        run_id=run_id,
                        status="failed",
                        symbols_total=len(symbols) if symbols else 0,
                        symbols_ok=0,
                        symbols_failed=1,
                        rows_upserted=0,
                        details={"source": SOURCE, "mode": normalized_mode},
                    )
                    conn.commit()
                except Exception:
                    conn.rollback()
            raise
        finally:
            client.close()
            conn.close()

    def _factor_start_date(
        self,
        conn,
        watermark_name: str,
        mode: str,
        requested_start: date | None,
        default_start: date,
    ) -> date | None:
        if mode == "full":
            return requested_start or default_start
        watermark = get_ingest_watermark(conn, watermark_name)
        if requested_start is not None:
            return requested_start
        if watermark is not None:
            return max(default_start, watermark + timedelta(days=1))
        if mode == "incremental":
            return None
        return default_start

    def _update_daily_factors(
        self,
        client: TushareClient,
        conn,
        mode: str,
        start_date: date | None,
        end_date: date,
        limit_dates: int | None,
    ) -> int:
        start = self._factor_start_date(
            conn,
            FACTOR_DAILY_WATERMARK,
            mode,
            start_date,
            DEFAULT_FACTOR_START_DATE,
        )
        if start is None:
            logger.info(
                "Daily factor watermark is missing; run "
                "`factors --mode daily` for the initial backfill"
            )
            return 0
        if start > end_date:
            logger.info("Daily factors are already current through {}", end_date)
            return 0
        fetch_start = (
            max(DEFAULT_FACTOR_START_DATE, start - timedelta(days=14))
            if mode == "incremental"
            else start
        )
        open_dates = self._open_dates(conn, fetch_start, end_date)
        if limit_dates is not None:
            open_dates = open_dates[: int(limit_dates)]
        filtered_dates = _filter_unpublished_current_day(open_dates)
        if len(filtered_dates) != len(open_dates):
            logger.info(
                "Excluding today's not-yet-published factor data from this run"
            )
        open_dates = filtered_dates
        if not open_dates:
            logger.info("No trading dates require daily factor updates")
            return 0

        total_rows = 0
        for index, trade_date in enumerate(open_dates, start=1):
            frames = fetch_daily_factor_frames(client, trade_date)
            if frames and not any(not frame.empty for frame in frames.values()):
                if trade_date == date.today():
                    logger.warning(
                        "Tushare daily factors for {} are not published yet; "
                        "stopping without advancing watermark",
                        trade_date,
                    )
                    break
            rows = upsert_factor_frames(conn, frames)
            if limit_dates is None:
                set_ingest_watermark(
                    conn,
                    FACTOR_DAILY_WATERMARK,
                    trade_date,
                    source=SOURCE,
                )
            conn.commit()
            total_rows += rows
            if index % 5 == 0 or index == len(open_dates):
                logger.info(
                    "Daily factors {}/{} dates, current={}, observations={}",
                    index,
                    len(open_dates),
                    trade_date,
                    total_rows,
                )
        return total_rows

    def _company_symbols(
        self,
        conn,
        start_date: date,
        end_date: date,
    ) -> list[str]:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT symbol
                FROM qlib.instruments
                WHERE source = %s
                  AND ipo_date <= %s
                  AND (out_date IS NULL OR out_date >= %s)
                ORDER BY symbol
                """,
                (SOURCE, end_date, start_date),
            )
            return [row["symbol"] for row in cur.fetchall()]

    def _update_company_factors(
        self,
        client: TushareClient,
        conn,
        mode: str,
        start_date: date | None,
        end_date: date,
        symbols: Sequence[str] | None,
    ) -> int:
        watermark = get_ingest_watermark(conn, FACTOR_COMPANY_WATERMARK)
        start = self._factor_start_date(
            conn,
            FACTOR_COMPANY_WATERMARK,
            mode,
            start_date,
            DEFAULT_FACTOR_START_DATE,
        )
        if start is None:
            logger.info(
                "Company factor watermark is missing; run "
                "`factors --mode company` for the initial backfill"
            )
            return 0
        if start > end_date:
            logger.info("Company factors are already current through {}", end_date)
            return 0

        if symbols:
            selected_symbols = list(symbols)
        elif mode == "incremental" and watermark is not None:
            disclosure_start = max(
                DEFAULT_FACTOR_START_DATE,
                start - timedelta(days=30),
            )
            disclosed = disclosed_symbols(client, disclosure_start, end_date)
            selected_symbols = []
            for ts_code in sorted(disclosed):
                try:
                    selected_symbols.append(ts_code_to_qlib_symbol(ts_code))
                except ValueError:
                    continue
        else:
            selected_symbols = self._company_symbols(conn, start, end_date)

        if not selected_symbols:
            if symbols is None:
                set_ingest_watermark(
                    conn,
                    FACTOR_COMPANY_WATERMARK,
                    end_date,
                    source=SOURCE,
                )
            conn.commit()
            logger.info("No company factor disclosures found for {}", end_date)
            return 0

        total_rows = 0
        processed = 0
        lookback_start = max(DEFAULT_FACTOR_START_DATE, start - timedelta(days=90))
        for index, symbol in enumerate(selected_symbols, start=1):
            if not is_a_share_symbol(symbol, ("sh", "sz", "bj")):
                continue
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT ipo_date FROM qlib.instruments WHERE symbol = %s",
                    (symbol,),
                )
                instrument = cur.fetchone()
            if instrument is None:
                continue
            ipo_date = _as_date(instrument["ipo_date"]) if instrument["ipo_date"] else None
            effective_start = max(lookback_start, ipo_date) if ipo_date else lookback_start
            if effective_start > end_date:
                continue
            frames = fetch_company_factor_frames(
                client,
                qlib_symbol_to_ts_code(symbol),
                effective_start,
                end_date,
            )
            total_rows += upsert_factor_frames(conn, frames)
            processed += 1
            if index % 25 == 0 or index == len(selected_symbols):
                conn.commit()
                logger.info(
                    "Company factors {}/{}, processed={}, observations={}",
                    index,
                    len(selected_symbols),
                    processed,
                    total_rows,
                )
        if symbols is None:
            set_ingest_watermark(
                conn,
                FACTOR_COMPANY_WATERMARK,
                end_date,
                source=SOURCE,
            )
        conn.commit()
        return total_rows

    def _update_index_factors(
        self,
        client: TushareClient,
        conn,
        mode: str,
        start_date: date | None,
        end_date: date,
    ) -> int:
        watermark = get_ingest_watermark(conn, FACTOR_INDEX_WATERMARK)
        start = self._factor_start_date(
            conn,
            FACTOR_INDEX_WATERMARK,
            mode,
            start_date,
            DEFAULT_FACTOR_START_DATE,
        )
        if start is None:
            logger.info(
                "Index factor watermark is missing; run "
                "`factors --mode index` for the initial backfill"
            )
            return 0
        if start > end_date:
            logger.info("Index factors are already current through {}", end_date)
            return 0
        refresh_membership = (
            mode in {"full", "index"}
            or watermark is None
            or (end_date - watermark).days >= 7
        )
        fetch_start = (
            max(DEFAULT_FACTOR_START_DATE, start - timedelta(days=14))
            if mode == "incremental"
            else start
        )
        frames = fetch_index_factor_frames(
            client,
            fetch_start,
            end_date,
            refresh_membership=refresh_membership,
        )
        rows = upsert_factor_frames(conn, frames)
        set_ingest_watermark(
            conn,
            FACTOR_INDEX_WATERMARK,
            end_date,
            source=SOURCE,
        )
        conn.commit()
        logger.info("Index factors refreshed through {}: {} observations", end_date, rows)
        return rows

    def _refresh_calendar(
        self,
        client: TushareClient,
        conn,
        start_date: date,
        end_date: date,
    ) -> date:
        logger.info("Refreshing Tushare calendar from {} to {}", start_date, end_date)
        frames = []
        for chunk_start, chunk_end in _date_chunks(start_date, end_date, years=1):
            frame = client.trade_cal(_tushare_date(chunk_start), _tushare_date(chunk_end))
            if not frame.empty:
                frames.append(frame)
        if not frames:
            raise RuntimeError("Tushare returned an empty trading calendar")
        calendar = pd.concat(frames, ignore_index=True).drop_duplicates("cal_date")
        calendar["trade_date"] = pd.to_datetime(calendar["cal_date"], format="%Y%m%d")
        calendar["is_trading_day"] = calendar["is_open"].astype(str).eq("1")
        open_dates = calendar.loc[calendar["is_trading_day"], "trade_date"]
        if open_dates.empty:
            raise RuntimeError("No trading day found in Tushare calendar")
        trade_end = open_dates.max().date()
        upsert_calendar(
            conn,
            [
                (row.trade_date.date(), bool(row.is_trading_day))
                for row in calendar.itertuples(index=False)
            ],
            source=SOURCE,
        )
        conn.commit()
        logger.info("Tushare calendar refreshed; latest trading day is {}", trade_end)
        return trade_end

    def _refresh_instruments(
        self,
        client: TushareClient,
        conn,
        markets: tuple[str, ...],
    ) -> set[str]:
        frames = []
        for list_status in ("L", "D", "P"):
            frame = client.stock_basic(list_status)
            if not frame.empty:
                frames.append(frame)
        if not frames:
            raise RuntimeError("Tushare returned an empty stock_basic result")
        stocks = pd.concat(frames, ignore_index=True).drop_duplicates(
            "ts_code", keep="first"
        )
        stocks = filter_a_share_rows(stocks, markets)
        rows = []
        for row in stocks.itertuples(index=False):
            symbol = ts_code_to_qlib_symbol(row.ts_code)
            exchange, code = split_symbol(symbol)
            list_status = str(row.list_status)
            name = str(row.name)
            rows.append(
                {
                    "symbol": symbol,
                    "code": code,
                    "exchange": exchange.upper(),
                    "name": name,
                    "security_type": 1,
                    "status": 0 if list_status == "D" else 1,
                    "ipo_date": _as_date(row.list_date),
                    "out_date": _as_date(row.delist_date),
                    "is_active": list_status == "L",
                    "source": SOURCE,
                }
            )
        upsert_instruments(conn, rows)
        conn.commit()
        known_symbols = {row["symbol"] for row in rows}
        logger.info("Tushare instruments refreshed: {}", len(rows))
        return known_symbols

    def _refresh_namechange(
        self,
        client: TushareClient,
        conn,
    ) -> int:
        frame = fetch_namechange_frame(client)
        if frame.empty:
            raise RuntimeError("Tushare returned an empty namechange result")
        rows = upsert_factor_frames(conn, {"namechange": frame})
        conn.commit()
        st_rows = frame["name"].astype(str).str.contains(
            "ST", case=False, na=False
        ).sum()
        logger.info(
            "Tushare namechange refreshed: {} rows, {} ST-labelled names",
            rows,
            int(st_rows),
        )
        return rows

    def _date_frames(
        self,
        client: TushareClient,
        trade_date: date,
        include_basic: bool,
    ) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
        api_date = _tushare_date(trade_date)
        daily = client.daily(api_date)
        factor = client.adj_factor(api_date)
        factor = self._complete_missing_factors(
            client, daily, factor, trade_date
        )
        if not daily.empty:
            if factor.empty:
                logger.warning(
                    "No usable adj_factor rows on {}; skipping date", trade_date
                )
                daily = daily.iloc[0:0].copy()
            else:
                available_codes = set(factor["ts_code"].astype(str))
                skipped = daily[~daily["ts_code"].astype(str).isin(available_codes)]
                if not skipped.empty:
                    skipped_codes = set(skipped["ts_code"].astype(str))
                    new_codes = sorted(
                        skipped_codes - self._skipped_factor_codes_logged
                    )
                    if new_codes:
                        logger.warning(
                            "Skipping stock-days without usable adj_factor on {}: {}",
                            trade_date,
                            ",".join(new_codes[:20]),
                        )
                        self._skipped_factor_codes_logged.update(new_codes)
                    daily = daily[
                        daily["ts_code"].astype(str).isin(available_codes)
                    ].copy()
        basic = client.daily_basic(api_date) if include_basic else pd.DataFrame()
        if (
            include_basic
            and not daily.empty
            and basic.empty
            and trade_date >= date.today() - timedelta(days=30)
        ):
            raise RuntimeError(
                f"Tushare returned empty daily_basic for recent open date {trade_date}"
            )
        return daily, factor, basic

    def _complete_missing_factors(
        self,
        client: TushareClient,
        daily: pd.DataFrame,
        factor: pd.DataFrame,
        trade_date: date,
    ) -> pd.DataFrame:
        if daily.empty:
            return factor
        valid_daily = filter_a_share_rows(daily, ("sh", "sz", "bj"))
        available = set(factor["ts_code"].astype(str)) if not factor.empty else set()
        missing = sorted(set(valid_daily["ts_code"].astype(str)) - available)
        if not missing:
            return factor
        missing = [
            ts_code
            for ts_code in missing
            if (ts_code, trade_date.year) not in self._missing_factor_years
            and trade_date >= self._factor_available_from.get(ts_code, date.min)
        ]
        if not missing:
            return factor

        logger.warning(
            "Trade-date adj_factor omitted {} codes on {}; querying per-stock fallback",
            len(missing),
            trade_date,
        )
        api_date = _tushare_date(trade_date)
        start = _tushare_date(date(max(1990, trade_date.year - 1), 1, 1))
        end = _tushare_date(date(min(2099, trade_date.year + 1), 12, 31))
        additions = []
        for ts_code in missing:
            history = client.stock_adj_factor(ts_code, start, end)
            if history.empty:
                self._missing_factor_years.add((ts_code, trade_date.year))
                continue
            history = history.copy()
            history["trade_date"] = history["trade_date"].astype(str)
            exact = history[history["trade_date"] == api_date]
            if not exact.empty:
                additions.append(exact.iloc[[0]])
                continue
            before = history[history["trade_date"] <= api_date].sort_values(
                "trade_date"
            )
            if not before.empty:
                row = before.iloc[[-1]].copy()
                row["trade_date"] = api_date
                additions.append(row)
                continue
            earliest = pd.to_datetime(history["trade_date"]).min().date()
            self._factor_available_from[ts_code] = earliest
        if additions:
            factor = pd.concat([factor, *additions], ignore_index=True)
            factor = factor.drop_duplicates(["ts_code", "trade_date"], keep="last")
        return factor

    @staticmethod
    def _filter_known_rows(
        bar_rows: Sequence[tuple],
        valuation_rows: Sequence[tuple],
        known_symbols: set[str],
    ) -> tuple[list[tuple], list[tuple]]:
        bars = [row for row in bar_rows if row[0] in known_symbols]
        valuations = [row for row in valuation_rows if row[0] in known_symbols]
        return bars, valuations

    @staticmethod
    def _open_dates(conn, start_date: date, end_date: date) -> list[date]:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT trade_date
                FROM qlib.trading_calendar
                WHERE is_trading_day
                  AND trade_date BETWEEN %s AND %s
                ORDER BY trade_date
                """,
                (start_date, end_date),
            )
            return [row["trade_date"] for row in cur.fetchall()]

    @staticmethod
    def _daily_lookback_start(
        conn,
        watermark: date,
        lookback_days: int,
    ) -> date:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT trade_date
                FROM qlib.trading_calendar
                WHERE is_trading_day
                  AND trade_date <= %s
                ORDER BY trade_date DESC
                LIMIT %s
                """,
                (watermark, lookback_days),
            )
            trade_dates = [row["trade_date"] for row in cur.fetchall()]
        return _select_daily_lookback_start(trade_dates, watermark, lookback_days)

    @staticmethod
    def _export_candidates(conn, mode: str) -> list[str]:
        with conn.cursor() as cur:
            if mode == "all":
                cur.execute(
                    """
                    SELECT s.symbol
                    FROM qlib.instrument_sync_state s
                    WHERE s.data_source = 'tushare'
                    ORDER BY s.symbol
                    """
                )
            else:
                cur.execute(
                    """
                    SELECT symbol
                    FROM qlib.instrument_sync_state
                    WHERE data_source = 'tushare'
                      AND last_trade_date IS NOT NULL
                      AND (
                          qlib_last_date IS NULL
                          OR qlib_last_date < last_trade_date
                      )
                    ORDER BY symbol
                    """
                )
            return [row["symbol"] for row in cur.fetchall()]

    @staticmethod
    def _new_symbols(conn) -> list[str]:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT i.symbol
                FROM qlib.instruments i
                WHERE i.is_active
                  AND i.source = 'tushare'
                  AND NOT EXISTS (
                      SELECT 1
                      FROM qlib.daily_bar b
                      WHERE b.symbol = i.symbol AND b.source = 'tushare'
                  )
                ORDER BY i.symbol
                """
            )
            return [row["symbol"] for row in cur.fetchall()]

    @staticmethod
    def _stale_state_symbols(conn) -> set[str]:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT b.symbol
                FROM qlib.daily_bar b
                LEFT JOIN qlib.instrument_sync_state s
                  ON s.symbol = b.symbol
                WHERE b.source = 'tushare'
                  AND (
                      s.last_trade_date IS NULL
                      OR b.trade_date > s.last_trade_date
                  )
                """
            )
            return {row["symbol"] for row in cur.fetchall()}

    @staticmethod
    def _date_symbols(conn, trade_date: date) -> list[str]:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT symbol
                FROM qlib.daily_bar
                WHERE source = 'tushare' AND trade_date = %s
                ORDER BY symbol
                """,
                (trade_date,),
            )
            return [row["symbol"] for row in cur.fetchall()]

    def _backfill_symbol(
        self,
        client: TushareClient,
        conn,
        symbol: str,
        end_date: date,
        markets: tuple[str, ...],
    ) -> tuple[int, set[str]]:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT ipo_date FROM qlib.instruments WHERE symbol = %s",
                (symbol,),
            )
            row = cur.fetchone()
        start_date = _as_date(row["ipo_date"]) if row and row["ipo_date"] else DEFAULT_START_DATE
        if not is_a_share_symbol(symbol, markets):
            return 0, set()
        ts_code = qlib_symbol_to_ts_code(symbol)
        total_rows = 0
        all_symbols: set[str] = set()
        for chunk_start, chunk_end in _date_chunks(start_date, end_date, years=5):
            daily = client.stock_history(
                ts_code, _tushare_date(chunk_start), _tushare_date(chunk_end)
            )
            if daily.empty:
                continue
            factor = client.stock_adj_factor(
                ts_code, _tushare_date(chunk_start), _tushare_date(chunk_end)
            )
            basic = client.stock_daily_basic(
                ts_code, _tushare_date(chunk_start), _tushare_date(chunk_end)
            )
            bar_rows, valuation_rows, symbols = build_daily_rows(
                daily,
                factor,
                basic,
                markets=markets,
            )
            total_rows += upsert_daily_data(conn, bar_rows, valuation_rows)
            all_symbols.update(symbols)
            conn.commit()
        return total_rows, all_symbols


if __name__ == "__main__":
    fire.Fire(TusharePipeline)
