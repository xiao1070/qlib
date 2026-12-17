from __future__ import annotations

import time
from contextlib import contextmanager
from datetime import date
from typing import Any, Callable, Iterable

import baostock as bs
import pandas as pd

from .config import is_a_share_symbol, to_baostock_symbol, to_qlib_symbol


HISTORY_FIELDS = (
    "date,code,open,high,low,close,preclose,volume,amount,"
    "adjustflag,turn,tradestatus,pctChg,isST,peTTM,pbMRQ,psTTM,pcfNcfTTM"
)


class BaoStockError(RuntimeError):
    pass


class BaoStockClient:
    def __init__(self, retries: int = 3, retry_delay: float = 1.0):
        self.retries = max(1, retries)
        self.retry_delay = max(0.0, retry_delay)

    def _retry(self, func: Callable[[], Any]) -> Any:
        last_error: Exception | None = None
        for attempt in range(self.retries):
            try:
                return func()
            except Exception as exc:  # baostock raises several exception types
                last_error = exc
                if attempt + 1 < self.retries:
                    time.sleep(self.retry_delay * (attempt + 1))
        assert last_error is not None
        raise last_error

    def login(self) -> None:
        result = self._retry(bs.login)
        if result.error_code != "0":
            raise BaoStockError(f"Baostock login failed: {result.error_code} {result.error_msg}")

    def logout(self) -> None:
        try:
            bs.logout()
        except Exception:
            pass

    @contextmanager
    def session(self):
        self.login()
        try:
            yield self
        finally:
            self.logout()

    @staticmethod
    def _result_to_frame(result: Any) -> pd.DataFrame:
        rows = []
        while (result.error_code == "0") and result.next():
            rows.append(result.get_row_data())
        if result.error_code != "0":
            raise BaoStockError(f"Baostock query failed: {result.error_code} {result.error_msg}")
        return pd.DataFrame(rows, columns=result.fields)

    def trade_calendar(self, start_date: date, end_date: date) -> pd.DataFrame:
        def query():
            result = bs.query_trade_dates(
                start_date=start_date.isoformat(),
                end_date=end_date.isoformat(),
            )
            return self._result_to_frame(result)

        frame = self._retry(query)
        if frame.empty:
            return frame
        frame["calendar_date"] = pd.to_datetime(frame["calendar_date"])
        frame["is_trading_day"] = frame["is_trading_day"].astype(str).eq("1")
        return frame

    def all_a_share_symbols(
        self,
        day: date | None = None,
        markets: tuple[str, ...] = ("sh", "sz"),
    ) -> pd.DataFrame:
        def query():
            result = bs.query_all_stock(day=day.isoformat() if day else "")
            return self._result_to_frame(result)

        frame = self._retry(query)
        if frame.empty:
            return pd.DataFrame(columns=["symbol", "baostock_symbol", "name", "trade_status"])
        frame["baostock_symbol"] = frame["code"].str.lower()
        frame["symbol"] = frame["baostock_symbol"].map(to_qlib_symbol)
        frame = frame[frame["symbol"].map(lambda value: is_a_share_symbol(value, markets))].copy()
        frame = frame.rename(columns={"code_name": "name", "tradeStatus": "trade_status"})
        return frame[["symbol", "baostock_symbol", "name", "trade_status"]].drop_duplicates("symbol")

    def stock_basic(self, symbol: str) -> dict[str, Any]:
        code = to_baostock_symbol(symbol)

        def query():
            result = bs.query_stock_basic(code=code)
            return self._result_to_frame(result)

        frame = self._retry(query)
        if frame.empty:
            return {}
        row = frame.iloc[0].to_dict()
        return {
            "security_type": int(row["type"]) if str(row.get("type", "")).isdigit() else None,
            "status": int(row["status"]) if str(row.get("status", "")).isdigit() else None,
            "ipo_date": pd.to_datetime(row.get("ipoDate"), errors="coerce").date()
            if pd.notna(row.get("ipoDate"))
            else None,
            "out_date": pd.to_datetime(row.get("outDate"), errors="coerce").date()
            if pd.notna(row.get("outDate"))
            else None,
        }

    def history(
        self,
        symbol: str,
        start_date: date,
        end_date: date,
        adjust_flag: int,
    ) -> pd.DataFrame:
        code = to_baostock_symbol(symbol)

        def query():
            result = bs.query_history_k_data_plus(
                code,
                HISTORY_FIELDS,
                start_date=start_date.isoformat(),
                end_date=end_date.isoformat(),
                frequency="d",
                adjustflag=str(adjust_flag),
            )
            return self._result_to_frame(result)

        return self._retry(query)


def convert_history(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return frame
    result = frame.copy()
    result["date"] = pd.to_datetime(result["date"])
    for column in (
        "open",
        "high",
        "low",
        "close",
        "preclose",
        "volume",
        "amount",
        "turn",
        "tradestatus",
        "pctChg",
        "isST",
        "peTTM",
        "pbMRQ",
        "psTTM",
        "pcfNcfTTM",
        "adjustflag",
    ):
        if column in result.columns:
            result[column] = pd.to_numeric(result[column], errors="coerce")
    return result


def merge_raw_and_hfq(raw: pd.DataFrame, hfq: pd.DataFrame) -> pd.DataFrame:
    raw = convert_history(raw)
    hfq = convert_history(hfq)
    if raw.empty or hfq.empty:
        return pd.DataFrame()
    raw_columns = {
        "date": "date",
        "code": "code",
        "open": "raw_open",
        "high": "raw_high",
        "low": "raw_low",
        "close": "raw_close",
        "preclose": "raw_preclose",
        "volume": "raw_volume",
        "amount": "raw_amount",
        "turn": "turnover_rate",
        "pctChg": "pct_chg",
        "tradestatus": "trade_status",
        "isST": "is_st",
        "peTTM": "pe_ttm",
        "pbMRQ": "pb_mrq",
        "psTTM": "ps_ttm",
        "pcfNcfTTM": "pcf_ncf_ttm",
        "adjustflag": "adjustment_flag",
    }
    hfq_columns = {
        "date": "date",
        "open": "hfq_open",
        "high": "hfq_high",
        "low": "hfq_low",
        "close": "hfq_close",
        "preclose": "hfq_preclose",
    }
    raw = raw[list(raw_columns)].rename(columns=raw_columns)
    hfq = hfq[list(hfq_columns)].rename(columns=hfq_columns)
    merged = raw.merge(hfq, on="date", how="inner", validate="one_to_one")
    valid = merged["raw_close"].gt(0) & merged["hfq_close"].gt(0)
    merged["hfq_ratio"] = merged["hfq_close"].div(merged["raw_close"]).where(valid)
    merged = merged.sort_values("date").reset_index(drop=True)
    return merged


def iter_symbols(frame: pd.DataFrame) -> Iterable[str]:
    return frame["symbol"].tolist()
