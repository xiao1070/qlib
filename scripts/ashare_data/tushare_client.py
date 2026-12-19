from __future__ import annotations

import time
from typing import Any

import pandas as pd
import requests
from loguru import logger


class TushareError(RuntimeError):
    pass


class TushareClient:
    """Minimal Tushare Pro REST client with a conservative global rate limit."""

    def __init__(
        self,
        token: str,
        api_url: str = "https://api.tushare.pro",
        requests_per_minute: int = 50,
        timeout: int = 60,
        retries: int = 4,
    ):
        if not token:
            raise ValueError("TUSHARE_TOKEN is required")
        self.token = token
        self.api_url = api_url
        self.requests_per_minute = max(1, requests_per_minute)
        self.min_interval = 60.0 / self.requests_per_minute
        self.timeout = timeout
        self.retries = max(1, retries)
        self.session = requests.Session()
        self._last_request_at = 0.0

    def close(self) -> None:
        self.session.close()

    def _throttle(self) -> None:
        elapsed = time.monotonic() - self._last_request_at
        if elapsed < self.min_interval:
            time.sleep(self.min_interval - elapsed)
        self._last_request_at = time.monotonic()

    def query(
        self,
        api_name: str,
        params: dict[str, Any] | None = None,
        fields: str = "",
    ) -> pd.DataFrame:
        payload = {
            "api_name": api_name,
            "token": self.token,
            "params": params or {},
            "fields": fields,
        }
        last_error: Exception | None = None
        for attempt in range(self.retries):
            self._throttle()
            try:
                response = self.session.post(self.api_url, json=payload, timeout=self.timeout)
                response.raise_for_status()
                body = response.json()
                code = int(body.get("code", -1))
                message = str(body.get("msg") or "")
                if code == 0:
                    data = body.get("data") or {}
                    columns = data.get("fields") or []
                    items = data.get("items") or []
                    return pd.DataFrame(items, columns=columns)

                if code == 40203 or "每分钟" in message or "频率" in message:
                    logger.warning(
                        "Tushare rate limit reached for {}; sleeping 65 seconds",
                        api_name,
                    )
                    time.sleep(65)
                    last_error = TushareError(f"{code}: {message}")
                    continue

                raise TushareError(f"Tushare {api_name} failed: {code}: {message}")
            except (requests.RequestException, ValueError) as exc:
                last_error = exc
                if attempt + 1 < self.retries:
                    time.sleep(min(30, 2 ** (attempt + 1)))
                    continue
                raise
        assert last_error is not None
        raise last_error

    def trade_cal(self, start_date: str, end_date: str, exchange: str = "SSE") -> pd.DataFrame:
        return self.query(
            "trade_cal",
            {
                "exchange": exchange,
                "start_date": start_date,
                "end_date": end_date,
            },
            fields="exchange,cal_date,is_open,pretrade_date",
        )

    def stock_basic(self, list_status: str) -> pd.DataFrame:
        return self.query(
            "stock_basic",
            {
                "exchange": "",
                "list_status": list_status,
            },
            fields=(
                "ts_code,symbol,name,area,industry,market,exchange,"
                "list_status,list_date,delist_date,is_hs,act_name,act_ent_type"
            ),
        )

    def namechange(
        self,
        ts_code: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        params = {
            key: value
            for key, value in (
                ("ts_code", ts_code),
                ("start_date", start_date),
                ("end_date", end_date),
            )
            if value
        }
        return self.query(
            "namechange",
            params,
            fields="ts_code,name,start_date,end_date,ann_date,change_reason",
        )

    def daily(self, trade_date: str) -> pd.DataFrame:
        return self.query(
            "daily",
            {"trade_date": trade_date},
            fields=(
                "ts_code,trade_date,open,high,low,close,pre_close,"
                "change,pct_chg,vol,amount"
            ),
        )

    def adj_factor(self, trade_date: str) -> pd.DataFrame:
        return self.query(
            "adj_factor",
            {"trade_date": trade_date},
            fields="ts_code,trade_date,adj_factor",
        )

    def daily_basic(self, trade_date: str) -> pd.DataFrame:
        return self.query(
            "daily_basic",
            {"trade_date": trade_date},
            fields=(
                "ts_code,trade_date,close,turnover_rate,turnover_rate_f,"
                "volume_ratio,pe,pe_ttm,pb,ps,ps_ttm,dv_ratio,dv_ttm,"
                "total_share,float_share,free_share,total_mv,circ_mv,limit_status"
            ),
        )

    def stock_history(self, ts_code: str, start_date: str, end_date: str) -> pd.DataFrame:
        return self.query(
            "daily",
            {
                "ts_code": ts_code,
                "start_date": start_date,
                "end_date": end_date,
            },
            fields=(
                "ts_code,trade_date,open,high,low,close,pre_close,"
                "change,pct_chg,vol,amount"
            ),
        )

    def stock_adj_factor(self, ts_code: str, start_date: str, end_date: str) -> pd.DataFrame:
        return self.query(
            "adj_factor",
            {
                "ts_code": ts_code,
                "start_date": start_date,
                "end_date": end_date,
            },
            fields="ts_code,trade_date,adj_factor",
        )

    def stock_daily_basic(self, ts_code: str, start_date: str, end_date: str) -> pd.DataFrame:
        return self.query(
            "daily_basic",
            {
                "ts_code": ts_code,
                "start_date": start_date,
                "end_date": end_date,
            },
            fields=(
                "ts_code,trade_date,close,turnover_rate,turnover_rate_f,"
                "volume_ratio,pe,pe_ttm,pb,ps,ps_ttm,dv_ratio,dv_ttm,"
                "total_share,float_share,free_share,total_mv,circ_mv,limit_status"
            ),
        )
