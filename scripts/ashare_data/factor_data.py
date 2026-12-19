from __future__ import annotations

import hashlib
import json
import math
from calendar import monthrange
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Iterable, Mapping

import pandas as pd
from psycopg.types.json import Jsonb

from .tushare_client import TushareClient
from .tushare_transform import ts_code_to_qlib_symbol


SOURCE = "tushare"

MAJOR_INDEX_CODES = (
    "000001.SH",
    "399001.SZ",
    "399006.SZ",
    "000016.SH",
    "000300.SH",
    "000688.SH",
    "000852.SH",
    "000905.SH",
)
INDEX_WEIGHT_CODES = ("000300.SH",)


@dataclass(frozen=True)
class DateBatchRequest:
    dataset: str
    api_name: str
    date_param: str
    page_size: int | None = None


DAILY_FACTOR_REQUESTS = (
    DateBatchRequest("stk_limit", "stk_limit", "trade_date", 5800),
    DateBatchRequest("suspend_d", "suspend_d", "trade_date", 5000),
    DateBatchRequest("moneyflow", "moneyflow", "trade_date", 6000),
    DateBatchRequest("margin_detail", "margin_detail", "trade_date", 6000),
    DateBatchRequest("block_trade", "block_trade", "trade_date", 1000),
    DateBatchRequest("dividend", "dividend", "ann_date", 2000),
    DateBatchRequest("stk_holdertrade", "stk_holdertrade", "ann_date", 3000),
    DateBatchRequest("pledge_detail", "pledge_detail", "ann_date", 1000),
    DateBatchRequest("share_float", "share_float", "ann_date", 6000),
    DateBatchRequest("repurchase", "repurchase", "ann_date", 2000),
    DateBatchRequest("forecast", "forecast", "ann_date", 3500),
    DateBatchRequest("express", "express", "ann_date", 3500),
    DateBatchRequest("top10_holders", "top10_holders", "ann_date", 6000),
    DateBatchRequest("top10_floatholders", "top10_floatholders", "ann_date", 6000),
    DateBatchRequest("stk_holdernumber", "stk_holdernumber", "ann_date", 3000),
)


COMPANY_FACTOR_REQUESTS = (
    ("income", "income", 6000),
    ("balancesheet", "balancesheet", 6000),
    ("cashflow", "cashflow", 6000),
    ("fina_indicator", "fina_indicator", 100),
    ("fina_audit", "fina_audit", 6000),
)


IDENTITY_FIELDS: dict[str, tuple[str, ...]] = {
    "namechange": ("ts_code", "name", "start_date", "end_date"),
    "stk_limit": ("ts_code", "trade_date"),
    "suspend_d": ("ts_code", "trade_date", "suspend_type", "suspend_timing"),
    "moneyflow": ("ts_code", "trade_date"),
    "margin_detail": ("ts_code", "trade_date"),
    "block_trade": ("ts_code", "trade_date", "price", "vol", "buyer", "seller"),
    "dividend": (
        "ts_code",
        "ann_date",
        "end_date",
        "div_proc",
        "stk_div",
        "cash_div_tax",
    ),
    "stk_holdertrade": (
        "ts_code",
        "ann_date",
        "holder_name",
        "in_de",
        "change_vol",
        "avg_price",
    ),
    "pledge_detail": (
        "ts_code",
        "ann_date",
        "holder_name",
        "pledge_amount",
        "start_date",
        "end_date",
        "pledgor",
    ),
    "share_float": (
        "ts_code",
        "ann_date",
        "float_date",
        "holder_name",
        "float_share",
        "share_type",
    ),
    "repurchase": ("ts_code", "ann_date", "end_date", "proc"),
    "forecast": ("ts_code", "ann_date", "end_date", "type", "first_ann_date"),
    "express": ("ts_code", "ann_date", "end_date"),
    "top10_holders": (
        "ts_code",
        "ann_date",
        "end_date",
        "holder_name",
        "holder_type",
    ),
    "top10_floatholders": (
        "ts_code",
        "ann_date",
        "end_date",
        "holder_name",
        "holder_type",
    ),
    "stk_holdernumber": ("ts_code", "ann_date", "end_date"),
    "hsgt_top10": ("trade_date", "ts_code", "market_type"),
    "income": (
        "ts_code",
        "ann_date",
        "f_ann_date",
        "end_date",
        "report_type",
        "comp_type",
        "update_flag",
    ),
    "balancesheet": (
        "ts_code",
        "ann_date",
        "f_ann_date",
        "end_date",
        "report_type",
        "comp_type",
        "update_flag",
    ),
    "cashflow": (
        "ts_code",
        "ann_date",
        "f_ann_date",
        "end_date",
        "report_type",
        "comp_type",
        "update_flag",
    ),
    "fina_indicator": ("ts_code", "ann_date", "end_date", "update_flag"),
    "fina_audit": ("ts_code", "ann_date", "end_date"),
    "index_classify": ("index_code", "src"),
    "index_member_all": (
        "l1_code",
        "l2_code",
        "l3_code",
        "ts_code",
        "in_date",
    ),
    "index_daily": ("ts_code", "trade_date"),
    "index_dailybasic": ("ts_code", "trade_date"),
    "index_weight": ("index_code", "con_code", "trade_date"),
}


def _tushare_date(value: date | datetime | pd.Timestamp) -> str:
    return value.strftime("%Y%m%d")


def _date_chunks(
    start_date: date,
    end_date: date,
    years: int = 5,
) -> Iterable[tuple[date, date]]:
    current = start_date
    while current <= end_date:
        chunk_end = min(date(current.year + years - 1, 12, 31), end_date)
        yield current, chunk_end
        current = chunk_end + timedelta(days=1)


def parse_date(value: Any) -> date | None:
    if value is None or value == "":
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, pd.Timestamp):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip().split(".")[0]
    if len(text) == 8 and text.isdigit():
        return datetime.strptime(text, "%Y%m%d").date()
    if len(text) == 6 and text.isdigit():
        year = int(text[:4])
        month = int(text[4:6])
        if 1 <= month <= 12:
            return date(year, month, 1)
    return pd.Timestamp(text).date()


def parse_interval_date(value: Any, *, interval_end: bool = False) -> date | None:
    if value is None or value == "":
        return None
    text = str(value).strip().split(".")[0]
    if len(text) == 6 and text.isdigit():
        year = int(text[:4])
        month = int(text[4:6])
        if 1 <= month <= 12:
            day = monthrange(year, month)[1] if interval_end else 1
            return date(year, month, day)
    return parse_date(value)


def quarter_ends(end_date: date, count: int = 8) -> list[date]:
    periods: list[date] = []
    year = end_date.year
    for quarter in (4, 3, 2, 1):
        month_day = {4: (12, 31), 3: (9, 30), 2: (6, 30), 1: (3, 31)}[quarter]
        period = date(year, *month_day)
        if period <= end_date:
            periods.append(period)
    previous_year = year - 1
    while len(periods) < count:
        for month_day in ((12, 31), (9, 30), (6, 30), (3, 31)):
            periods.append(date(previous_year, *month_day))
            if len(periods) >= count:
                break
        previous_year -= 1
    return periods


def _json_value(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (datetime, date, pd.Timestamp)):
        return value.isoformat()
    if hasattr(value, "item"):
        try:
            value = value.item()
        except (TypeError, ValueError):
            pass
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return value


def _record_key(dataset: str, payload: Mapping[str, Any]) -> str:
    fields = IDENTITY_FIELDS.get(dataset)
    identity = (
        {field: payload.get(field) for field in fields}
        if fields
        else dict(payload)
    )
    serialized = json.dumps(
        identity,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(f"{dataset}:{serialized}".encode("utf-8")).hexdigest()


def _stock_symbol(ts_code: Any) -> str | None:
    if not ts_code:
        return None
    try:
        return ts_code_to_qlib_symbol(str(ts_code))
    except ValueError:
        return None


def build_factor_rows(
    dataset: str,
    frame: pd.DataFrame,
    source: str = SOURCE,
) -> list[tuple[Any, ...]]:
    if frame.empty:
        return []
    rows: dict[str, tuple[Any, ...]] = {}
    for raw in frame.to_dict("records"):
        payload = {key: _json_value(value) for key, value in raw.items()}
        key = _record_key(dataset, payload)
        is_index_dataset = dataset.startswith("index_")
        if dataset == "index_member_all":
            symbol = _stock_symbol(payload.get("ts_code"))
        elif dataset == "index_weight":
            symbol = _stock_symbol(payload.get("con_code"))
        else:
            symbol = None if is_index_dataset else _stock_symbol(payload.get("ts_code"))
        index_code = None
        if dataset == "index_member_all":
            index_code = payload.get("l3_code") or payload.get("l2_code")
        elif is_index_dataset:
            index_code = payload.get("index_code") or payload.get("ts_code")
        start_value = payload.get("start_date") or payload.get("in_date")
        end_value = payload.get("end_date") or payload.get("out_date")
        rows[key] = (
            dataset,
            key,
            symbol,
            str(index_code) if index_code else None,
            parse_date(payload.get("trade_date")),
            parse_date(payload.get("ann_date") or payload.get("f_ann_date")),
            parse_interval_date(start_value, interval_end=False),
            parse_interval_date(end_value, interval_end=True),
            Jsonb(payload),
            source,
        )
    return list(rows.values())


def upsert_factor_frame(
    conn,
    dataset: str,
    frame: pd.DataFrame,
    source: str = SOURCE,
) -> int:
    rows = build_factor_rows(dataset, frame, source=source)
    if not rows:
        return 0
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO qlib.factor_observation (
                dataset, record_key, symbol, index_code,
                trade_date, ann_date, start_date, end_date,
                payload, source
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (dataset, record_key) DO UPDATE
            SET symbol = EXCLUDED.symbol,
                index_code = EXCLUDED.index_code,
                trade_date = EXCLUDED.trade_date,
                ann_date = EXCLUDED.ann_date,
                start_date = EXCLUDED.start_date,
                end_date = EXCLUDED.end_date,
                payload = EXCLUDED.payload,
                source = EXCLUDED.source,
                updated_at = now()
            """,
            rows,
        )
    return len(rows)


def upsert_factor_frames(conn, frames: Mapping[str, pd.DataFrame]) -> int:
    return sum(
        upsert_factor_frame(conn, dataset, frame)
        for dataset, frame in frames.items()
    )


def _query_paged(
    client: TushareClient,
    api_name: str,
    params: Mapping[str, Any],
    page_size: int | None,
    fields: str = "",
) -> pd.DataFrame:
    if page_size is None:
        if fields:
            return client.query(api_name, dict(params), fields=fields)
        return client.query(api_name, dict(params))
    frames: list[pd.DataFrame] = []
    offset = 0
    previous: pd.DataFrame | None = None
    for _ in range(100):
        query_params = {**params, "limit": page_size, "offset": offset}
        if fields:
            frame = client.query(api_name, query_params, fields=fields)
        else:
            frame = client.query(api_name, query_params)
        if frame.empty:
            break
        if previous is not None and previous.equals(frame):
            raise RuntimeError(f"{api_name} ignored offset pagination")
        frames.append(frame)
        previous = frame
        if len(frame) < page_size:
            break
        offset += len(frame)
    return _concat_frames(frames)


def fetch_namechange_frame(client: TushareClient) -> pd.DataFrame:
    return _query_paged(
        client,
        "namechange",
        {},
        10000,
        fields="ts_code,name,start_date,end_date,ann_date,change_reason",
    )


def fetch_daily_factor_frames(
    client: TushareClient,
    trade_date: date,
) -> dict[str, pd.DataFrame]:
    api_date = _tushare_date(trade_date)
    frames: dict[str, pd.DataFrame] = {}
    for request in DAILY_FACTOR_REQUESTS:
        frames[request.dataset] = _query_paged(
            client,
            request.api_name,
            {request.date_param: api_date},
            request.page_size,
        )

    hsgt_frames = [
        client.query(
            "hsgt_top10",
            {"trade_date": api_date, "market_type": market_type},
        )
        for market_type in ("1", "3")
    ]
    nonempty = [frame for frame in hsgt_frames if not frame.empty]
    frames["hsgt_top10"] = (
        pd.concat(nonempty, ignore_index=True) if nonempty else pd.DataFrame()
    )
    return frames


def fetch_company_factor_frames(
    client: TushareClient,
    ts_code: str,
    start_date: date,
    end_date: date,
) -> dict[str, pd.DataFrame]:
    params = {
        "ts_code": ts_code,
        "start_date": _tushare_date(start_date),
        "end_date": _tushare_date(end_date),
    }
    return {
        dataset: _query_paged(client, api_name, params, page_size)
        for dataset, api_name, page_size in COMPANY_FACTOR_REQUESTS
    }


def disclosed_symbols(
    client: TushareClient,
    start_date: date,
    end_date: date,
) -> set[str]:
    symbols: set[str] = set()
    for period in quarter_ends(end_date):
        frame = _query_paged(
            client,
            "disclosure_date",
            {"end_date": _tushare_date(period)},
            6000,
        )
        if frame.empty:
            continue
        for row in frame.to_dict("records"):
            announced = parse_date(row.get("actual_date") or row.get("ann_date"))
            if announced is None or not start_date <= announced <= end_date:
                continue
            ts_code = row.get("ts_code")
            if ts_code:
                symbols.add(str(ts_code))
    return symbols


def _concat_frames(frames: Iterable[pd.DataFrame]) -> pd.DataFrame:
    nonempty = [frame for frame in frames if not frame.empty]
    return pd.concat(nonempty, ignore_index=True) if nonempty else pd.DataFrame()


def fetch_index_factor_frames(
    client: TushareClient,
    start_date: date,
    end_date: date,
    refresh_membership: bool = True,
) -> dict[str, pd.DataFrame]:
    frames: dict[str, pd.DataFrame] = {}
    if refresh_membership:
        classify = _query_paged(client, "index_classify", {"src": "SW2021"}, 6000)
        frames["index_classify"] = classify
        if not classify.empty:
            level_column = "level" if "level" in classify.columns else None
            level_one = (
                classify[classify[level_column].astype(str).str.upper().eq("L1")]
                if level_column
                else classify
            )
            l1_codes = (
                level_one["index_code"].dropna().astype(str).drop_duplicates().tolist()
                if "index_code" in level_one.columns
                else []
            )
            frames["index_member_all"] = _concat_frames(
                _query_paged(
                    client,
                    "index_member_all",
                    {"l1_code": code, "is_new": is_new},
                    2000,
                )
                for code in l1_codes
                for is_new in ("Y", "N")
            )

    start = _tushare_date(start_date)
    end = _tushare_date(end_date)
    frames["index_daily"] = _concat_frames(
        _query_paged(
            client,
            "index_daily",
            {"ts_code": ts_code, "start_date": start, "end_date": end},
            8000,
        )
        for ts_code in MAJOR_INDEX_CODES
    )
    frames["index_dailybasic"] = _concat_frames(
        _query_paged(
            client,
            "index_dailybasic",
            {
                "ts_code": ts_code,
                "start_date": _tushare_date(chunk_start),
                "end_date": _tushare_date(chunk_end),
            },
            3000,
        )
        for ts_code in MAJOR_INDEX_CODES
        for chunk_start, chunk_end in _date_chunks(start_date, end_date, years=10)
    )
    frames["index_weight"] = _concat_frames(
        _query_paged(
            client,
            "index_weight",
            {"index_code": ts_code, "start_date": start, "end_date": end},
            6000,
        )
        for ts_code in INDEX_WEIGHT_CODES
    )
    return frames
