from __future__ import annotations

import shutil
import struct
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path
from typing import Iterable

import numpy as np
import pandas as pd
from loguru import logger

from scripts.dump_bin import DumpDataAll, DumpDataUpdate

from .db import fetch_rows_for_date, fetch_symbol_rows
from .index_export import export_index_qlib
from .qlib_export_utils import to_qlib_frame


EXPORT_COLUMNS = [
    "date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "vwap",
    "factor",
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
    "turnover_rate",
    "pct_chg",
    "is_st",
    "trade_status",
    "limit_status",
]

PRICE_COLUMNS = {
    "open",
    "high",
    "low",
    "close",
    "volume",
    "vwap",
    "factor",
}

VALUATION_REPAIR_COLUMNS = (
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
)


def _write_symbol_csv(
    conn,
    symbol: str,
    base_hfq_close: float,
    target_dir: Path,
    start_date: date | None = None,
    calendar: list[pd.Timestamp] | None = None,
) -> tuple[int, date | None]:
    rows = fetch_symbol_rows(conn, symbol, start_date=start_date)
    if not rows:
        return 0, None
    frame = pd.DataFrame(rows)
    qlib_frame = to_qlib_frame(frame, base_hfq_close)
    validate_qlib_frame(qlib_frame)
    qlib_frame = qlib_frame[EXPORT_COLUMNS]
    if start_date is not None and calendar:
        qlib_frame = _pad_update_frame(qlib_frame, start_date, calendar)
    qlib_frame.to_csv(target_dir / f"{symbol}.csv", index=False)
    return len(qlib_frame), qlib_frame["date"].max().date()


def _load_qlib_calendar(data_dir: Path) -> list[pd.Timestamp]:
    calendar_path = data_dir / "calendars" / "day.txt"
    if not calendar_path.exists():
        raise FileNotFoundError(
            f"{calendar_path} does not exist; run a full export first"
        )
    return [
        pd.Timestamp(value.strip())
        for value in calendar_path.read_text(encoding="utf-8").splitlines()
        if value.strip()
    ]


def _pad_update_frame(
    frame: pd.DataFrame,
    start_date: date,
    calendar: list[pd.Timestamp],
) -> pd.DataFrame:
    start = pd.Timestamp(start_date)
    end = frame["date"].max()
    calendar_dates = [item for item in calendar if start <= item <= end]
    if not calendar_dates:
        return frame
    aligned = frame.set_index("date").reindex(pd.DatetimeIndex(calendar_dates))
    return aligned.rename_axis("date").reset_index()


def export_qlib(
    conn,
    symbols: list[str],
    sync_states: dict[str, dict],
    data_dir: Path,
    export_dir: Path,
    mode: str,
    max_workers: int = 8,
    keep_export: bool = False,
    export_index: bool = True,
) -> dict[str, date]:
    mode = mode.lower()
    if mode not in {"all", "update"}:
        raise ValueError("mode must be 'all' or 'update'")
    if mode == "update" and not (data_dir / "instruments" / "all.txt").exists():
        raise FileNotFoundError(
            f"{data_dir / 'instruments' / 'all.txt'} does not exist; run a full export first"
        )
    update_calendar = _load_qlib_calendar(data_dir) if mode == "update" else None

    if export_dir.exists():
        shutil.rmtree(export_dir)
    export_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    exported: dict[str, date] = {}
    skipped = 0
    for index, symbol in enumerate(symbols, start=1):
        state = sync_states.get(symbol, {})
        base = state.get("base_hfq_close")
        if base is None:
            raise ValueError(f"{symbol} has no base_hfq_close; run a full download first")
        start_date = state.get("qlib_last_date") if mode == "update" else None
        if mode == "update" and start_date is not None:
            # qlib_last_date has already been exported; fetch strictly newer rows.
            start_date = date.fromordinal(start_date.toordinal() + 1)
        row_count, last_date = _write_symbol_csv(
            conn,
            symbol,
            float(base),
            export_dir,
            start_date=start_date,
            calendar=update_calendar,
        )
        if row_count == 0 or last_date is None:
            skipped += 1
            continue
        exported[symbol] = last_date
        if index % 250 == 0:
            logger.info("Prepared {}/{} symbols for Qlib export", index, len(symbols))

    logger.info(
        "Prepared {} symbols with new rows for Qlib export; skipped {}",
        len(exported),
        skipped,
    )
    if exported:
        dump_kwargs = {
            "data_path": str(export_dir),
            "qlib_dir": str(data_dir),
            "freq": "day",
            "max_workers": max_workers,
            "date_field_name": "date",
            "file_suffix": ".csv",
            "include_fields": ",".join(EXPORT_COLUMNS),
        }
        if mode == "all":
            DumpDataAll(**dump_kwargs)()
        else:
            DumpDataUpdate(**dump_kwargs)()

    if not keep_export:
        shutil.rmtree(export_dir, ignore_errors=True)
    if export_index:
        export_index_qlib(conn, data_dir)
    return exported


def rebuild_qlib_symbols(
    conn,
    data_dir: Path,
    symbols: Iterable[str],
    base_hfq_by_symbol: dict[str, float],
) -> int:
    """Rebuild complete feature bins for selected symbols without changing metadata."""
    calendar = _load_qlib_calendar(data_dir)
    calendar_positions = {item: index for index, item in enumerate(calendar)}
    rebuilt = 0
    for symbol in symbols:
        base = base_hfq_by_symbol.get(symbol)
        if not base:
            raise ValueError(f"{symbol} has no base_hfq_close")
        rows = fetch_symbol_rows(conn, symbol)
        if not rows:
            continue
        frame = to_qlib_frame(pd.DataFrame(rows), float(base))
        validate_qlib_frame(frame)
        frame = frame[EXPORT_COLUMNS]
        first_date = frame["date"].min()
        last_date = frame["date"].max()
        if first_date not in calendar_positions or last_date not in calendar_positions:
            raise ValueError(f"{symbol} dates are not present in the Qlib calendar")
        calendar_dates = [
            item for item in calendar if first_date <= item <= last_date
        ]
        aligned = frame.set_index("date").reindex(pd.DatetimeIndex(calendar_dates))
        start_index = calendar_positions[first_date]
        feature_dir = data_dir / "features" / symbol.lower()
        feature_dir.mkdir(parents=True, exist_ok=True)
        header = np.array([start_index], dtype="<f4")
        for field in EXPORT_COLUMNS[1:]:
            values = aligned[field].astype("<f4").to_numpy()
            bin_path = feature_dir / f"{field}.day.bin"
            temp_path = feature_dir / f".{field}.day.bin.tmp"
            np.hstack([header, values]).astype("<f4").tofile(str(temp_path))
            temp_path.replace(bin_path)
        rebuilt += 1
    return rebuilt


def validate_qlib_frame(frame: pd.DataFrame) -> None:
    required = {"date", "open", "high", "low", "close", "volume", "factor"}
    missing = required - set(frame.columns)
    if missing:
        raise ValueError(f"Qlib frame is missing columns: {sorted(missing)}")
    if frame["date"].duplicated().any():
        raise ValueError("Qlib frame contains duplicate dates")
    if frame["date"].is_monotonic_increasing is False:
        raise ValueError("Qlib frame dates must be sorted ascending")
    finite = frame.replace([np.inf, -np.inf], np.nan).loc[
        frame["trade_status"].eq(1) & frame["volume"].gt(0)
    ]
    if not finite.empty and not np.isfinite(finite["close"]).all():
        raise ValueError("Qlib frame contains invalid close prices on active trading days")


def repair_qlib_date(
    conn,
    data_dir: Path,
    trade_date: date,
    base_hfq_by_symbol: dict[str, float],
    fields: Iterable[str] | None = None,
) -> int:
    """Overwrite non-null values at one calendar position in Qlib feature bins."""
    calendar_path = data_dir / "calendars" / "day.txt"
    calendar = calendar_path.read_text(encoding="utf-8").splitlines()
    target_text = trade_date.isoformat()
    try:
        calendar_index = calendar.index(target_text)
    except ValueError as exc:
        raise ValueError(f"{target_text} is not in {calendar_path}") from exc

    rows = fetch_rows_for_date(conn, trade_date)
    if not rows:
        return 0
    frame = pd.DataFrame(rows)
    selected_fields = tuple(
        field
        for field in (fields or EXPORT_COLUMNS[1:])
        if field in EXPORT_COLUMNS[1:]
    )
    needs_price_transform = any(field in PRICE_COLUMNS for field in selected_fields)
    tasks: list[tuple[str, list[tuple[str, float]]]] = []
    for symbol, group in frame.groupby("symbol", sort=True):
        if needs_price_transform:
            base = base_hfq_by_symbol.get(symbol)
            if not base:
                continue
            qlib_row = to_qlib_frame(group, float(base)).iloc[0]
        else:
            qlib_row = group.iloc[0]
        updates = []
        for field in selected_fields:
            if field not in qlib_row.index:
                continue
            value = qlib_row[field]
            if pd.isna(value):
                continue
            updates.append((field, float(value)))
        if updates:
            tasks.append((symbol.lower(), updates))

    def repair_symbol(task: tuple[str, list[tuple[str, float]]]) -> int:
        symbol, updates = task
        feature_dir = data_dir / "features" / symbol
        changed = False
        for field, value in updates:
            bin_path = feature_dir / f"{field}.day.bin"
            if not bin_path.exists():
                continue
            try:
                with bin_path.open("r+b", buffering=0) as handle:
                    header = handle.read(4)
                    if len(header) != 4:
                        continue
                    start_index = int(struct.unpack("<f", header)[0])
                    local_index = calendar_index - start_index
                    if local_index < 0:
                        continue
                    offset = 4 * (local_index + 1)
                    handle.seek(offset)
                    old = handle.read(4)
                    if len(old) != 4:
                        continue
                    packed = struct.pack("<f", value)
                    if old != packed:
                        handle.seek(offset)
                        handle.write(packed)
                        changed = True
            except OSError as exc:
                logger.warning("Unable to repair {} for {}: {}", field, symbol, exc)
        return int(changed)

    total = len(tasks)
    repaired = 0
    with ThreadPoolExecutor(max_workers=8) as pool:
        for index, changed in enumerate(pool.map(repair_symbol, tasks), start=1):
            repaired += changed
            if index % 1000 == 0 or index == total:
                logger.info(
                    "Qlib date repair progress {}/{} symbols, changed={}",
                    index,
                    total,
                    repaired,
                )
    return repaired
