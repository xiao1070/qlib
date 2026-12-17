from __future__ import annotations

from typing import Iterable

import numpy as np
import pandas as pd

from .config import is_a_share_symbol


def ts_code_to_qlib_symbol(ts_code: str) -> str:
    code, separator, exchange = str(ts_code).strip().upper().partition(".")
    if not separator or len(code) != 6 or exchange not in {"SH", "SZ", "BJ"}:
        raise ValueError(f"Unsupported Tushare code: {ts_code}")
    return f"{exchange}{code}"


def qlib_symbol_to_ts_code(symbol: str) -> str:
    normalized = symbol.strip().upper()
    if len(normalized) != 8 or normalized[:2] not in {"SH", "SZ", "BJ"}:
        raise ValueError(f"Unsupported Qlib symbol: {symbol}")
    return f"{normalized[2:]}.{normalized[:2]}"


def filter_a_share_rows(
    frame: pd.DataFrame,
    markets: Iterable[str] = ("sh", "sz", "bj"),
) -> pd.DataFrame:
    if frame.empty:
        return frame.copy()
    result = frame.copy()
    result = result[
        result["ts_code"]
        .astype(str)
        .str.match(r"^\d{6}\.(SH|SZ|BJ)$", case=False, na=False)
    ].copy()
    if result.empty:
        return result
    result["symbol"] = result["ts_code"].map(ts_code_to_qlib_symbol)
    market_tuple = tuple(markets)
    result = result[
        result["symbol"].map(lambda symbol: is_a_share_symbol(symbol, market_tuple))
    ].copy()
    return result


def _none(value):
    if value is None or pd.isna(value):
        return None
    return value


def _int_or_none(value):
    if value is None or pd.isna(value):
        return None
    return int(round(float(value)))


def build_daily_rows(
    daily: pd.DataFrame,
    adj_factor: pd.DataFrame,
    daily_basic: pd.DataFrame | None,
    markets: Iterable[str] = ("sh", "sz", "bj"),
    st_symbols: set[str] | None = None,
) -> tuple[list[tuple], list[tuple], set[str]]:
    """Convert one Tushare trade date into daily_bar and daily_valuation rows."""
    if daily.empty:
        return [], [], set()

    base = filter_a_share_rows(daily, markets)
    if base.empty:
        return [], [], set()
    factor = adj_factor[["ts_code", "adj_factor"]].copy()
    if "trade_date" in adj_factor.columns:
        factor["trade_date"] = adj_factor["trade_date"].astype(str)
        base["trade_date"] = base["trade_date"].astype(str)
        base = base.merge(
            factor,
            on=["ts_code", "trade_date"],
            how="left",
            validate="one_to_one",
        )
    else:
        factor = factor.drop_duplicates("ts_code", keep="last")
        base = base.merge(factor, on="ts_code", how="left", validate="one_to_one")
    if base["adj_factor"].isna().any():
        missing = base.loc[base["adj_factor"].isna(), "ts_code"].head(10).tolist()
        raise ValueError(f"Missing adj_factor for {len(missing)} sampled codes: {missing}")

    basic = daily_basic.copy() if daily_basic is not None else pd.DataFrame()
    if not basic.empty:
        basic = basic.drop(columns=["close"], errors="ignore")
        basic = basic.drop_duplicates(["ts_code", "trade_date"])
        base = base.merge(basic, on=["ts_code", "trade_date"], how="left", validate="one_to_one")

    base["trade_date"] = pd.to_datetime(base["trade_date"], format="%Y%m%d")
    base = base.sort_values(["symbol", "trade_date"])
    bar_rows: list[tuple] = []
    valuation_rows: list[tuple] = []
    symbols: set[str] = set()
    for row in base.itertuples(index=False):
        trade_date = row.trade_date.date()
        symbol = row.symbol
        symbols.add(symbol)
        factor_value = float(row.adj_factor)
        raw_open = _none(row.open)
        raw_high = _none(row.high)
        raw_low = _none(row.low)
        raw_close = _none(row.close)
        raw_preclose = _none(row.pre_close)
        raw_volume = _int_or_none(float(row.vol) * 100) if not pd.isna(row.vol) else None
        raw_amount = float(row.amount) * 1000 if not pd.isna(row.amount) else None
        hfq_open = raw_open * factor_value if raw_open is not None else None
        hfq_high = raw_high * factor_value if raw_high is not None else None
        hfq_low = raw_low * factor_value if raw_low is not None else None
        hfq_close = raw_close * factor_value if raw_close is not None else None
        hfq_preclose = raw_preclose * factor_value if raw_preclose is not None else None

        bar_rows.append(
            (
                symbol,
                trade_date,
                raw_open,
                raw_high,
                raw_low,
                raw_close,
                raw_preclose,
                raw_volume,
                raw_amount,
                hfq_open,
                hfq_high,
                hfq_low,
                hfq_close,
                hfq_preclose,
                factor_value,
                _none(getattr(row, "turnover_rate", np.nan)),
                _none(row.pct_chg),
                1,
                None,
                1,
                "tushare",
            )
        )
        valuation_rows.append(
            (
                symbol,
                trade_date,
                _none(getattr(row, "pe_ttm", np.nan)),
                _none(getattr(row, "pb", np.nan)),
                _none(getattr(row, "ps_ttm", np.nan)),
                None,
                _none(getattr(row, "turnover_rate_f", np.nan)),
                _none(getattr(row, "volume_ratio", np.nan)),
                _none(getattr(row, "pe", np.nan)),
                _none(getattr(row, "pb", np.nan)),
                _none(getattr(row, "ps", np.nan)),
                _none(getattr(row, "dv_ratio", np.nan)),
                _none(getattr(row, "dv_ttm", np.nan)),
                _none(getattr(row, "total_share", np.nan)),
                _none(getattr(row, "float_share", np.nan)),
                _none(getattr(row, "free_share", np.nan)),
                _none(getattr(row, "total_mv", np.nan)),
                _none(getattr(row, "circ_mv", np.nan)),
                _int_or_none(getattr(row, "limit_status", np.nan)),
                "tushare",
            )
        )
    return bar_rows, valuation_rows, symbols
