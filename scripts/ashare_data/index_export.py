from __future__ import annotations

from bisect import bisect_left
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

import numpy as np
import pandas as pd
from loguru import logger

from scripts.dump_bin import DumpDataBase

from .config import to_qlib_symbol
from .tushare_transform import ts_code_to_qlib_symbol


BENCHMARK_QLIB_CODE = "SH000300"
BENCHMARK_TS_CODE = "000300.SH"
CSI300_INDEX_CODES = (BENCHMARK_TS_CODE, "399300.SZ")
CSI300_INSTRUMENT_NAME = "csi300"

INDEX_EXPORT_COLUMNS = [
    "date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "vwap",
    "factor",
    "turnover_rate",
    "turnover_rate_f",
    "pe",
    "pe_ttm",
    "pb",
    "total_mv",
    "float_mv",
    "total_share",
    "float_share",
    "free_share",
    "pct_chg",
    "trade_status",
]


class _FrameDumper(DumpDataBase):
    def dump(self) -> None:
        return None


def _parse_date(value: Any) -> date | None:
    if value is None or value == "":
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(value, pd.Timestamp):
        return value.date()
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip().split(".")[0]
    if len(text) == 8 and text.isdigit():
        return datetime.strptime(text, "%Y%m%d").date()
    return pd.Timestamp(text).date()


def _number(series: Any) -> pd.Series:
    return pd.to_numeric(series, errors="coerce")


def _symbol_from_tushare(code: Any) -> str:
    value = str(code).strip()
    if "." in value:
        return ts_code_to_qlib_symbol(value)
    return to_qlib_symbol(value)


def build_index_qlib_frame(
    daily_payloads: Sequence[Mapping[str, Any]],
    basic_payloads: Sequence[Mapping[str, Any]] = (),
) -> pd.DataFrame:
    if not daily_payloads:
        return pd.DataFrame(columns=INDEX_EXPORT_COLUMNS)
    daily = pd.DataFrame(daily_payloads).copy()
    daily["trade_date"] = daily["trade_date"].astype(str)
    daily = daily.drop_duplicates("trade_date", keep="last")
    daily["date"] = pd.to_datetime(daily["trade_date"], format="%Y%m%d")

    frame = pd.DataFrame({"date": daily["date"]})
    for source, target in (
        ("open", "open"),
        ("high", "high"),
        ("low", "low"),
        ("close", "close"),
        ("vol", "volume"),
        ("pct_chg", "pct_chg"),
    ):
        frame[target] = _number(daily[source]) if source in daily else np.nan
    frame["vwap"] = frame["close"]
    frame["factor"] = 1.0
    frame["trade_status"] = 1

    if basic_payloads:
        basic = pd.DataFrame(basic_payloads).copy()
        basic["trade_date"] = basic["trade_date"].astype(str)
        basic = basic.drop_duplicates("trade_date", keep="last")
        basic["date"] = pd.to_datetime(basic["trade_date"], format="%Y%m%d")
        valuation_columns = (
            "turnover_rate",
            "turnover_rate_f",
            "pe",
            "pe_ttm",
            "pb",
            "total_mv",
            "float_mv",
            "total_share",
            "float_share",
            "free_share",
        )
        for column in valuation_columns:
            if column in basic:
                frame[column] = frame["date"].map(
                    basic.set_index("date")[column].pipe(pd.to_numeric, errors="coerce")
                )
            else:
                frame[column] = np.nan
    else:
        for column in (
            "turnover_rate",
            "turnover_rate_f",
            "pe",
            "pe_ttm",
            "pb",
            "total_mv",
            "float_mv",
            "total_share",
            "float_share",
            "free_share",
        ):
            frame[column] = np.nan

    for column in INDEX_EXPORT_COLUMNS:
        if column not in frame:
            frame[column] = np.nan
    frame["trade_status"] = frame["trade_status"].fillna(1).astype(int)
    return frame[INDEX_EXPORT_COLUMNS].sort_values("date").reset_index(drop=True)


def _load_calendar(data_dir: Path) -> list[pd.Timestamp]:
    calendar_path = data_dir / "calendars" / "day.txt"
    if not calendar_path.exists():
        raise FileNotFoundError(
            f"Qlib calendar does not exist: {calendar_path}; run the stock full export first"
        )
    return _FrameDumper._read_calendars(calendar_path)


def _write_frame_to_features(
    data_dir: Path,
    symbol: str,
    frame: pd.DataFrame,
    include_fields: Sequence[str],
) -> int:
    calendar = _load_calendar(data_dir)
    frame = frame.copy()
    frame["symbol"] = symbol
    feature_dir = data_dir / "features" / symbol.lower()
    if feature_dir.exists():
        import shutil

        shutil.rmtree(feature_dir)
    dumper = _FrameDumper(
        data_path=str(data_dir),
        qlib_dir=str(data_dir),
        freq="day",
        max_workers=1,
        date_field_name="date",
        file_suffix=".csv",
        include_fields=",".join(include_fields),
    )
    dumper._mode = DumpDataBase.ALL_MODE
    dumper._dump_bin(frame, calendar)
    return len(frame)


def _fetch_index_payloads(
    conn,
    dataset: str,
    ts_code: str,
) -> list[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT payload
            FROM qlib.factor_observation
            WHERE dataset = %s
              AND payload->>'ts_code' = %s
            ORDER BY trade_date
            """,
            (dataset, ts_code),
        )
        return [row["payload"] for row in cur.fetchall()]


def export_index_benchmark(
    conn,
    data_dir: Path,
    symbol: str = BENCHMARK_QLIB_CODE,
    ts_code: str = BENCHMARK_TS_CODE,
) -> int:
    daily = _fetch_index_payloads(conn, "index_daily", ts_code)
    if not daily:
        logger.warning("No index_daily observations found for {}", ts_code)
        return 0
    basic = _fetch_index_payloads(conn, "index_dailybasic", ts_code)
    frame = build_index_qlib_frame(daily, basic)
    rows = _write_frame_to_features(
        data_dir,
        symbol,
        frame,
        INDEX_EXPORT_COLUMNS,
    )
    logger.info(
        "Exported Qlib index benchmark {}: {} rows through {}",
        symbol,
        rows,
        frame["date"].max().date(),
    )
    return rows


def build_csi300_intervals(
    snapshots: pd.DataFrame,
    calendar: Sequence[date | datetime | pd.Timestamp],
    stale_after_days: int = 45,
) -> list[tuple[str, date, date]]:
    if snapshots.empty:
        return []
    frame = snapshots[["trade_date", "con_code"]].copy()
    frame["trade_date"] = frame["trade_date"].map(_parse_date)
    frame["symbol"] = frame["con_code"].map(_symbol_from_tushare)
    frame = frame.dropna(subset=["trade_date", "symbol"])
    if frame.empty:
        return []

    calendar_dates = sorted(
        {
            pd.Timestamp(value).date()
            for value in calendar
        }
    )
    if not calendar_dates:
        raise ValueError("Qlib trading calendar is empty")

    grouped = {
        snapshot_date: set(group["symbol"].tolist())
        for snapshot_date, group in frame.groupby("trade_date", sort=True)
    }
    snapshot_dates = sorted(grouped)
    previous_members: set[str] = set()
    active_starts: dict[str, date] = {}
    intervals: list[tuple[str, date, date]] = []

    for position, snapshot_date in enumerate(snapshot_dates):
        members = grouped[snapshot_date]
        if position > 0 and previous_members:
            exit_index = bisect_left(calendar_dates, snapshot_date)
            exit_end = (
                calendar_dates[exit_index - 1]
                if exit_index > 0
                else snapshot_date - timedelta(days=1)
            )
            for symbol in previous_members - members:
                start = active_starts.pop(symbol, None)
                if start is not None and start <= exit_end:
                    intervals.append((symbol, start, exit_end))
        for symbol in members - previous_members:
            active_starts[symbol] = snapshot_date
        previous_members = members

    last_snapshot = snapshot_dates[-1]
    calendar_end = calendar_dates[-1]
    # Extend current members to today only when the latest monthly snapshots
    # are fresh enough. A stale snapshot must not silently create future names.
    final_end = (
        calendar_end
        if (calendar_end - last_snapshot).days <= stale_after_days
        else last_snapshot
    )
    for symbol, start in active_starts.items():
        if start <= final_end:
            intervals.append((symbol, start, final_end))
    return sorted(intervals, key=lambda item: (item[1], item[0], item[2]))


def _fetch_csi300_snapshots(conn) -> pd.DataFrame:
    with conn.cursor() as cur:
        for index_code in CSI300_INDEX_CODES:
            cur.execute(
                """
                SELECT trade_date,
                       payload->>'con_code' AS con_code
                FROM qlib.factor_observation
                WHERE dataset = 'index_weight'
                  AND payload->>'index_code' = %s
                  AND trade_date IS NOT NULL
                  AND payload->>'con_code' IS NOT NULL
                ORDER BY trade_date, payload->>'con_code'
                """,
                (index_code,),
            )
            rows = cur.fetchall()
            if rows:
                return pd.DataFrame(rows)
    return pd.DataFrame(columns=["trade_date", "con_code"])


def _available_stock_symbols(data_dir: Path) -> set[str] | None:
    instruments_path = data_dir / "instruments" / "all.txt"
    if not instruments_path.exists():
        return None
    symbols: set[str] = set()
    for line in instruments_path.read_text(encoding="utf-8").splitlines():
        parts = line.split("\t")
        if parts and parts[0].strip():
            symbols.add(parts[0].strip().upper())
    return symbols


def export_csi300_instruments(
    conn,
    data_dir: Path,
    market_name: str = CSI300_INSTRUMENT_NAME,
) -> dict[str, Any]:
    snapshots = _fetch_csi300_snapshots(conn)
    if snapshots.empty:
        logger.warning("No CSI300 index_weight observations are available")
        return {"symbols": 0, "intervals": 0, "last_snapshot": None}
    calendar = _load_calendar(data_dir)
    intervals = build_csi300_intervals(snapshots, calendar)
    available = _available_stock_symbols(data_dir)
    if available is not None:
        filtered = [item for item in intervals if item[0] in available]
        skipped = len(intervals) - len(filtered)
        if skipped:
            logger.warning(
                "Skipped {} CSI300 intervals whose stock features are not exported",
                skipped,
            )
        intervals = filtered
    if not intervals:
        raise ValueError("CSI300 membership produced no usable intervals")

    target = data_dir / "instruments" / f"{market_name.lower()}.txt"
    target.parent.mkdir(parents=True, exist_ok=True)
    content = "".join(
        f"{symbol}\t{start.isoformat()}\t{end.isoformat()}\n"
        for symbol, start, end in intervals
    )
    temp = target.with_suffix(target.suffix + ".tmp")
    temp.write_text(content, encoding="utf-8")
    temp.replace(target)

    last_snapshot = snapshots["trade_date"].map(_parse_date).max()
    symbols = {symbol for symbol, _, _ in intervals}
    logger.info(
        "Exported CSI300 instruments {}: {} symbols, {} intervals, last_snapshot={}",
        target,
        len(symbols),
        len(intervals),
        last_snapshot,
    )
    return {
        "symbols": len(symbols),
        "intervals": len(intervals),
        "last_snapshot": last_snapshot,
    }


def export_index_qlib(conn, data_dir: Path) -> dict[str, Any]:
    if not (data_dir / "calendars" / "day.txt").exists():
        logger.warning(
            "Qlib directory is not initialized at {}; skipping index export",
            data_dir,
        )
        return {"benchmark_rows": 0, "csi300_symbols": 0, "csi300_intervals": 0}
    benchmark_rows = export_index_benchmark(conn, data_dir)
    membership = export_csi300_instruments(conn, data_dir)
    return {
        "benchmark_rows": benchmark_rows,
        "csi300_symbols": membership["symbols"],
        "csi300_intervals": membership["intervals"],
        "csi300_last_snapshot": membership["last_snapshot"],
    }
