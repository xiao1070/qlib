from __future__ import annotations

import numpy as np
import pandas as pd


def to_qlib_frame(rows: pd.DataFrame, base_hfq_close: float) -> pd.DataFrame:
    """Create Qlib's adjusted fields from raw and backward-adjusted prices.

    Qlib normalizes each instrument's first available close to one. Tushare's
    raw close multiplied by its cumulative adjustment factor is append-only
    across corporate actions, which is why it is used for normalized history.
    """
    if rows.empty:
        return rows.copy()
    if base_hfq_close <= 0:
        raise ValueError("base_hfq_close must be positive")

    frame = rows.copy()
    date_column = "trade_date" if "trade_date" in frame.columns else "date"
    if date_column not in frame.columns:
        raise ValueError("rows must contain either trade_date or date")
    frame["date"] = pd.to_datetime(frame[date_column])
    frame = frame.sort_values("date").drop_duplicates("date", keep="last")

    for column in (
        "raw_open",
        "raw_high",
        "raw_low",
        "raw_close",
        "raw_volume",
        "raw_amount",
        "hfq_open",
        "hfq_high",
        "hfq_low",
        "hfq_close",
        "trade_status",
        "turnover_rate",
        "pct_chg",
        "is_st",
        "pe_ttm",
        "pb_mrq",
        "ps_ttm",
        "pcf_ncf_ttm",
    ):
        if column not in frame.columns:
            frame[column] = np.nan

    active = (
        frame["trade_status"].eq(1)
        & frame["raw_volume"].gt(0)
        & frame["raw_close"].gt(0)
        & frame["hfq_close"].gt(0)
    )
    frame["open"] = frame["hfq_open"].div(base_hfq_close).where(active)
    frame["high"] = frame["hfq_high"].div(base_hfq_close).where(active)
    frame["low"] = frame["hfq_low"].div(base_hfq_close).where(active)
    frame["close"] = frame["hfq_close"].div(base_hfq_close).where(active)

    # Qlib convention: factor = adjusted_price / original_price.
    # Therefore close / factor recovers the raw close.
    frame["factor"] = frame["close"].div(frame["raw_close"]).where(active)
    frame["volume"] = frame["raw_volume"].div(frame["factor"]).where(active)

    raw_vwap = frame["raw_amount"].div(frame["raw_volume"])
    hfq_ratio = frame["hfq_close"].div(frame["raw_close"])
    frame["vwap"] = raw_vwap.mul(hfq_ratio).div(base_hfq_close).where(active)

    for column in (
        "open",
        "high",
        "low",
        "close",
        "volume",
        "vwap",
        "factor",
    ):
        frame.loc[~active, column] = np.nan

    frame["trade_status"] = frame["trade_status"].fillna(0).astype("int64")
    return frame.reset_index(drop=True)
