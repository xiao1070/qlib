from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd

from scripts.ashare_data.baostock_client import merge_raw_and_hfq
from scripts.ashare_data.config import (
    is_a_share_symbol,
    parse_symbols,
    to_baostock_symbol,
    to_qlib_symbol,
)
from scripts.ashare_data.factor_data import (
    _query_paged,
    build_factor_rows,
    disclosed_symbols,
    fetch_daily_factor_frames,
    fetch_namechange_frame,
    parse_interval_date,
    quarter_ends,
)
from scripts.ashare_data.index_export import (
    _write_frame_to_features,
    build_csi300_intervals,
    build_index_qlib_frame,
)
from scripts.ashare_data.qlib_export import _pad_update_frame
from scripts.ashare_data.qlib_export_utils import to_qlib_frame
from scripts.ashare_data.pipeline import _parse_markets
from scripts.ashare_data.tushare_transform import (
    build_daily_rows,
    filter_a_share_rows,
    qlib_symbol_to_ts_code,
    ts_code_to_qlib_symbol,
)
from scripts.ashare_data.tushare_client import TushareClient
from scripts.ashare_data.tushare_pipeline import (
    TusharePipeline,
    _filter_unpublished_current_day,
    _select_daily_lookback_start,
)


def test_symbol_conversion():
    assert to_qlib_symbol("sh.600000") == "SH600000"
    assert to_baostock_symbol("SZ000001") == "sz.000001"
    assert is_a_share_symbol("SH688001")
    assert is_a_share_symbol("SZ300750")
    assert is_a_share_symbol("SZ302132")
    assert not is_a_share_symbol("SH000001")
    assert parse_symbols(("sh.600000", "SZ000001")) == ["SH600000", "SZ000001"]
    assert _parse_markets(("SH", "sz,SH")) == ("sh", "sz")


def test_pad_update_frame_fills_suspended_trading_day():
    frame = pd.DataFrame(
        {
            "date": pd.to_datetime(["2026-12-15", "2026-12-17"]),
            "close": [1.0, 2.0],
            "trade_status": [1, 1],
        }
    )
    calendar = list(pd.to_datetime(["2026-12-14", "2026-12-15", "2026-12-16", "2026-12-17"]))
    padded = _pad_update_frame(frame, date(2026, 12, 15), calendar)
    assert list(padded["date"]) == list(pd.to_datetime(["2026-12-15", "2026-12-16", "2026-12-17"]))
    assert pd.isna(padded.loc[padded["date"] == pd.Timestamp("2026-12-16"), "close"]).all()
    assert padded.loc[padded["date"] == pd.Timestamp("2026-12-17"), "close"].iloc[0] == 2.0


def test_daily_incremental_lookback_covers_five_trading_days():
    calendar = [
        date(2026, 12, 10),
        date(2026, 12, 11),
        date(2026, 12, 14),
        date(2026, 12, 15),
        date(2026, 12, 16),
        date(2026, 12, 17),
    ]
    assert _select_daily_lookback_start(calendar, date(2026, 12, 17), 5) == date(
        2026, 12, 11
    )
    assert _select_daily_lookback_start([], date(2026, 12, 17), 5) == date(
        2026, 12, 18
    )


def _raw_frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "date": ["2024-01-02", "2024-01-03"],
            "code": ["sh.600000", "sh.600000"],
            "open": ["10.0", "10.5"],
            "high": ["10.8", "10.9"],
            "low": ["9.9", "10.4"],
            "close": ["10.5", "10.8"],
            "preclose": ["10.0", "10.5"],
            "volume": ["1000", "1200"],
            "amount": ["10400", "12800"],
            "adjustflag": ["3", "3"],
            "turn": ["0.5", "0.6"],
            "tradestatus": ["1", "1"],
            "pctChg": ["5.0", "2.857"],
            "isST": ["0", "0"],
            "peTTM": ["12.0", "12.2"],
            "pbMRQ": ["1.1", "1.12"],
            "psTTM": ["2.0", "2.1"],
            "pcfNcfTTM": ["8.0", "8.2"],
        }
    )


def _hfq_frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "date": ["2024-01-02", "2024-01-03"],
            "code": ["sh.600000", "sh.600000"],
            "open": ["20.0", "21.0"],
            "high": ["21.6", "21.8"],
            "low": ["19.8", "20.8"],
            "close": ["21.0", "21.6"],
            "preclose": ["20.0", "21.0"],
            "volume": ["1000", "1200"],
            "amount": ["10400", "12800"],
            "adjustflag": ["1", "1"],
            "turn": ["0.5", "0.6"],
            "tradestatus": ["1", "1"],
            "pctChg": ["5.0", "2.857"],
            "isST": ["0", "0"],
            "peTTM": ["12.0", "12.2"],
            "pbMRQ": ["1.1", "1.12"],
            "psTTM": ["2.0", "2.1"],
            "pcfNcfTTM": ["8.0", "8.2"],
        }
    )


def test_merge_and_qlib_normalization():
    merged = merge_raw_and_hfq(_raw_frame(), _hfq_frame())
    frame = to_qlib_frame(merged, base_hfq_close=merged.iloc[0]["hfq_close"])

    assert frame.iloc[0]["close"] == 1.0
    assert np.isclose(frame.iloc[1]["close"], 21.6 / 21.0)
    assert np.isclose(frame.iloc[1]["close"] / frame.iloc[1]["factor"], 10.8)
    assert np.isclose(frame.iloc[1]["volume"], 1200 / frame.iloc[1]["factor"])
    assert np.isfinite(frame["vwap"]).all()


def test_suspended_row_is_nan():
    raw = _raw_frame()
    hfq = _hfq_frame()
    raw.loc[1, "tradestatus"] = "0"
    raw.loc[1, "volume"] = "0"
    hfq.loc[1, "tradestatus"] = "0"
    hfq.loc[1, "volume"] = "0"
    merged = merge_raw_and_hfq(raw, hfq)
    frame = to_qlib_frame(merged, base_hfq_close=merged.iloc[0]["hfq_close"])

    assert pd.isna(frame.iloc[1]["close"])
    assert pd.isna(frame.iloc[1]["volume"])
    assert pd.isna(frame.iloc[1]["factor"])


def test_tushare_transform():
    assert ts_code_to_qlib_symbol("600000.SH") == "SH600000"
    assert qlib_symbol_to_ts_code("SZ000001") == "000001.SZ"
    daily = pd.DataFrame(
        {
            "ts_code": ["600000.SH", "000001.SZ"],
            "trade_date": ["20261211", "20261211"],
            "open": [10.0, 12.0],
            "high": [10.5, 12.5],
            "low": [9.8, 11.8],
            "close": [10.2, 12.2],
            "pre_close": [10.0, 12.0],
            "change": [0.2, 0.2],
            "pct_chg": [2.0, 1.67],
            "vol": [1234.0, 5678.0],
            "amount": [1234.5, 6789.0],
        }
    )
    factors = pd.DataFrame(
        {
            "ts_code": ["600000.SH", "000001.SZ"],
            "trade_date": ["20261211", "20261211"],
            "adj_factor": [2.0, 1.5],
        }
    )
    basic = pd.DataFrame(
        {
            "ts_code": ["600000.SH", "000001.SZ"],
            "trade_date": ["20261211", "20261211"],
            "close": [10.2, 12.2],
            "turnover_rate": [0.8, 1.2],
            "turnover_rate_f": [1.0, 1.5],
            "volume_ratio": [1.1, 0.9],
            "pe": [10.0, 11.0],
            "pe_ttm": [9.5, 10.5],
            "pb": [1.2, 1.4],
            "ps": [2.0, 2.2],
            "ps_ttm": [1.9, 2.1],
            "limit_status": [3.0, 0.0],
        }
    )
    bars, valuations, symbols = build_daily_rows(daily, factors, basic)

    assert symbols == {"SH600000", "SZ000001"}
    assert len(bars) == 2
    assert bars[0][7] == 123400
    assert np.isclose(bars[0][8], 1234500.0)
    assert np.isclose(bars[0][12], 20.4)
    assert valuations[0][2] == 9.5
    assert valuations[0][3] == 1.2
    assert valuations[0][18] == 3
    assert isinstance(valuations[0][18], int)


def test_tushare_transform_supports_multi_date_single_stock_history():
    daily = pd.DataFrame(
        {
            "ts_code": ["302132.SZ", "302132.SZ"],
            "trade_date": ["20261211", "20261214"],
            "open": [10.0, 10.5],
            "high": [10.5, 11.0],
            "low": [9.8, 10.3],
            "close": [10.2, 10.8],
            "pre_close": [10.0, 10.2],
            "change": [0.2, 0.6],
            "pct_chg": [2.0, 5.88],
            "vol": [100.0, 120.0],
            "amount": [102.0, 125.0],
        }
    )
    factors = pd.DataFrame(
        {
            "ts_code": ["302132.SZ", "302132.SZ"],
            "trade_date": ["20261211", "20261214"],
            "adj_factor": [2.0, 2.0],
        }
    )

    bars, valuations, symbols = build_daily_rows(daily, factors, None)

    assert symbols == {"SZ302132"}
    assert len(bars) == 2
    assert bars[0][0] == "SZ302132"
    assert bars[1][12] == 21.6
    assert len(valuations) == 2


def test_tushare_client_response_parsing():
    class FakeResponse:
        def raise_for_status(self):
            return None

        def json(self):
            return {
                "code": 0,
                "msg": None,
                "data": {
                    "fields": ["ts_code", "trade_date", "close"],
                    "items": [["600000.SH", "20261211", 10.2]],
                },
            }

    class FakeSession:
        def __init__(self):
            self.payload = None

        def post(self, url, json, timeout):
            self.payload = json
            return FakeResponse()

        def close(self):
            return None

    client = TushareClient("test-token", requests_per_minute=60000)
    fake_session = FakeSession()
    client.session = fake_session
    result = client.query("daily", {"trade_date": "20261211"}, "ts_code,trade_date,close")

    assert result.iloc[0]["close"] == 10.2
    assert fake_session.payload["api_name"] == "daily"
    assert fake_session.payload["params"]["trade_date"] == "20261211"


def test_tushare_nonstandard_codes_are_filtered():
    frame = pd.DataFrame(
        {
            "ts_code": ["600000.SH", "T600018.SH", "000001.SZ"],
            "name": ["浦发银行", "非标准代码", "平安银行"],
        }
    )
    result = filter_a_share_rows(frame)
    assert result["symbol"].tolist() == ["SH600000", "SZ000001"]


def test_missing_adj_factor_uses_stock_fallback():
    class FakeClient:
        def stock_adj_factor(self, ts_code, start_date, end_date):
            return pd.DataFrame(
                {
                    "ts_code": [ts_code],
                    "trade_date": ["19910117"],
                    "adj_factor": [1.0],
                }
            )

    daily = pd.DataFrame(
        {
            "ts_code": ["000004.SZ", "000005.SZ"],
            "trade_date": ["19910117", "19910117"],
        }
    )
    factor = pd.DataFrame(
        {
            "ts_code": ["000005.SZ"],
            "trade_date": ["19910117"],
            "adj_factor": [1.0],
        }
    )
    completed = TusharePipeline()._complete_missing_factors(
        FakeClient(), daily, factor, pd.Timestamp("1991-01-17").date()
    )
    assert set(completed["ts_code"]) == {"000004.SZ", "000005.SZ"}


def test_unresolved_adj_factor_is_not_guessed():
    class FakeClient:
        def __init__(self):
            self.calls = 0

        def stock_adj_factor(self, ts_code, start_date, end_date):
            self.calls += 1
            return pd.DataFrame(columns=["ts_code", "trade_date", "adj_factor"])

    daily = pd.DataFrame(
        {"ts_code": ["000022.SZ"], "trade_date": ["19930505"]}
    )
    factor = pd.DataFrame(columns=["ts_code", "trade_date", "adj_factor"])
    client = FakeClient()
    pipeline = TusharePipeline()
    completed = pipeline._complete_missing_factors(
        client, daily, factor, pd.Timestamp("1993-05-05").date()
    )
    assert completed.empty
    pipeline._complete_missing_factors(
        client, daily, factor, pd.Timestamp("1993-05-06").date()
    )
    assert client.calls == 1


def test_current_day_is_excluded_before_daily_data_publication():
    from datetime import datetime

    dates = [
        pd.Timestamp("2026-12-16").date(),
        pd.Timestamp("2026-12-17").date(),
    ]
    assert _filter_unpublished_current_day(
        dates, now=datetime(2026, 12, 17, 12, 5)
    ) == [dates[0]]
    assert _filter_unpublished_current_day(
        dates, now=datetime(2026, 12, 17, 17, 0)
    ) == dates


def test_factor_rows_preserve_payload_and_query_keys():
    frame = pd.DataFrame(
        {
            "ts_code": ["600000.SH"],
            "trade_date": ["20250430"],
            "net_mf_amount": [123.4],
            "buy_lg_amount": [50.0],
        }
    )

    rows = build_factor_rows("moneyflow", frame)

    assert len(rows) == 1
    dataset, key, symbol, index_code, trade_date, _, _, _, payload, source = rows[0]
    assert dataset == "moneyflow"
    assert len(key) == 64
    assert symbol == "SH600000"
    assert index_code is None
    assert trade_date.isoformat() == "2025-04-30"
    assert payload.obj["net_mf_amount"] == 123.4
    assert source == "tushare"


def test_namechange_rows_preserve_history_interval():
    frame = pd.DataFrame(
        {
            "ts_code": ["000620.SZ"],
            "name": ["*ST新联"],
            "start_date": ["20230505"],
            "end_date": ["20240520"],
            "ann_date": ["20230429"],
            "change_reason": ["*ST"],
        }
    )

    rows = build_factor_rows("namechange", frame)

    assert len(rows) == 1
    dataset, _, symbol, _, _, ann_date, start_date, end_date, payload, _ = rows[0]
    assert dataset == "namechange"
    assert symbol == "SZ000620"
    assert ann_date.isoformat() == "2023-04-29"
    assert start_date.isoformat() == "2023-05-05"
    assert end_date.isoformat() == "2024-05-20"
    assert payload.obj["name"] == "*ST新联"


def test_namechange_fetch_uses_offset_pagination_and_fields():
    class FakeClient:
        def __init__(self):
            self.calls = []

        def query(self, api_name, params, fields=""):
            self.calls.append((api_name, dict(params), fields))
            size = 10000 if params["offset"] == 0 else 1
            return pd.DataFrame(
                {
                    "ts_code": ["000620.SZ"] * size,
                    "name": ["*ST新联"] * size,
                    "start_date": ["20230505"] * size,
                    "end_date": ["20240520"] * size,
                }
            )

    client = FakeClient()
    result = fetch_namechange_frame(client)

    assert len(result) == 10001
    assert [call[1]["offset"] for call in client.calls] == [0, 10000]
    assert all(call[0] == "namechange" for call in client.calls)
    assert "change_reason" in client.calls[0][2]


def test_index_membership_extracts_symbol_and_industry_range():
    frame = pd.DataFrame(
        {
            "l1_code": ["801010.SI"],
            "l2_code": ["801011.SI"],
            "l3_code": ["850111.SI"],
            "ts_code": ["600000.SH"],
            "in_date": ["20200102"],
            "out_date": ["20240620"],
        }
    )

    rows = build_factor_rows("index_member_all", frame)

    dataset, _, symbol, index_code, _, _, start_date, end_date, _, _ = rows[0]
    assert dataset == "index_member_all"
    assert symbol == "SH600000"
    assert index_code == "850111.SI"
    assert start_date.isoformat() == "2020-01-02"
    assert end_date.isoformat() == "2024-06-20"


def test_quarter_ends_are_ordered_and_bounded():
    periods = quarter_ends(pd.Timestamp("2025-05-20").date(), count=6)
    assert periods[:3] == [
        pd.Timestamp("2025-03-31").date(),
        pd.Timestamp("2024-12-31").date(),
        pd.Timestamp("2024-09-30").date(),
    ]
    assert len(periods) == 6
    assert periods == sorted(periods, reverse=True)


def test_six_digit_year_month_interval_dates():
    assert parse_interval_date("201305").isoformat() == "2013-05-01"
    assert parse_interval_date("201305", interval_end=True).isoformat() == "2013-05-31"


def test_daily_factor_fetch_covers_market_and_event_interfaces():
    class FakeClient:
        def __init__(self):
            self.calls = []

        def query(self, api_name, params):
            self.calls.append((api_name, params))
            if api_name == "hsgt_top10":
                return pd.DataFrame({"ts_code": [params["market_type"]]})
            return pd.DataFrame({"ts_code": ["600000.SH"]})

    client = FakeClient()
    frames = fetch_daily_factor_frames(
        client,
        pd.Timestamp("2025-04-30").date(),
    )

    assert "moneyflow" in frames
    assert "top10_holders" in frames
    assert len(frames["hsgt_top10"]) == 2
    apis = {api_name for api_name, _ in client.calls}
    assert "stk_limit" in apis
    assert "margin_detail" in apis
    assert "share_float" in apis
    assert "hsgt_top10" in apis


def test_factor_query_uses_offset_pagination():
    class FakeClient:
        def __init__(self):
            self.offsets = []

        def query(self, api_name, params):
            self.offsets.append(params["offset"])
            size = 6000 if params["offset"] == 0 else 1
            return pd.DataFrame(
                {
                    "ts_code": [
                        f"600{index:03d}.SH" for index in range(size)
                    ],
                    "ann_date": ["20250430"] * size,
                }
            )

    client = FakeClient()
    result = _query_paged(
        client,
        "top10_holders",
        {"ann_date": "20250430"},
        6000,
    )
    assert len(result) == 6001
    assert client.offsets == [0, 6000]


def test_disclosed_symbols_uses_actual_date_window():
    class FakeClient:
        def query(self, api_name, params):
            assert api_name == "disclosure_date"
            period = params["end_date"]
            if period == "20250331":
                return pd.DataFrame(
                    {
                        "ts_code": ["600000.SH", "000001.SZ"],
                        "actual_date": ["20250429", ""],
                        "ann_date": ["20250428", "20250420"],
                    }
                )
            return pd.DataFrame()

    symbols = disclosed_symbols(
        FakeClient(),
        pd.Timestamp("2025-04-29").date(),
        pd.Timestamp("2025-04-29").date(),
    )
    assert symbols == {"600000.SH"}


def test_build_index_benchmark_frame_with_valuation():
    daily = [
        {
            "ts_code": "000300.SH",
            "trade_date": "20250429",
            "open": 3700.0,
            "high": 3720.0,
            "low": 3690.0,
            "close": 3710.0,
            "vol": 1000.0,
            "pct_chg": 0.5,
        },
        {
            "ts_code": "000300.SH",
            "trade_date": "20250430",
            "open": 3711.0,
            "high": 3730.0,
            "low": 3700.0,
            "close": 3720.0,
            "vol": 1200.0,
            "pct_chg": 0.27,
        },
    ]
    basic = [
        {
            "ts_code": "000300.SH",
            "trade_date": "20250430",
            "pe_ttm": 12.21,
            "pb": 1.27,
            "turnover_rate": 0.44,
        }
    ]

    frame = build_index_qlib_frame(daily, basic)

    assert len(frame) == 2
    assert frame.iloc[0]["factor"] == 1.0
    assert frame.iloc[0]["vwap"] == frame.iloc[0]["close"]
    assert frame.iloc[1]["pe_ttm"] == 12.21
    assert frame.iloc[1]["trade_status"] == 1


def test_csi300_intervals_handle_exit_and_reentry():
    calendar = list(pd.bdate_range("2025-01-02", "2025-05-15"))
    snapshots = pd.DataFrame(
        [
            ("2025-01-31", "600000.SH"),
            ("2025-01-31", "000001.SZ"),
            ("2025-02-28", "000001.SZ"),
            ("2025-03-31", "600000.SH"),
            ("2025-04-30", "600000.SH"),
        ],
        columns=["trade_date", "con_code"],
    )

    intervals = build_csi300_intervals(snapshots, calendar)

    assert intervals == [
        (
            "SH600000",
            pd.Timestamp("2025-01-31").date(),
            pd.Timestamp("2025-02-27").date(),
        ),
        (
            "SZ000001",
            pd.Timestamp("2025-01-31").date(),
            pd.Timestamp("2025-03-28").date(),
        ),
        (
            "SH600000",
            pd.Timestamp("2025-03-31").date(),
            pd.Timestamp("2025-05-15").date(),
        ),
    ]


def test_index_frame_writer_uses_global_calendar_start_index(tmp_path):
    data_dir = tmp_path / "qlib_data"
    calendars_dir = data_dir / "calendars"
    calendars_dir.mkdir(parents=True)
    (calendars_dir / "day.txt").write_text(
        "\n".join(["2025-01-02", "2025-01-03", "2025-01-06", "2025-01-07"]) + "\n",
        encoding="utf-8",
    )
    frame = pd.DataFrame(
        {
            "date": pd.to_datetime(["2025-01-06", "2025-01-07"]),
            "open": [1.0, 2.0],
            "high": [2.0, 3.0],
            "low": [0.5, 1.5],
            "close": [1.5, 2.5],
            "volume": [100.0, 200.0],
            "vwap": [1.5, 2.5],
            "factor": [1.0, 1.0],
        }
    )

    _write_frame_to_features(
        data_dir,
        "SH000300",
        frame,
        ["date", "open", "high", "low", "close", "volume", "vwap", "factor"],
    )

    close_bin = data_dir / "features" / "sh000300" / "close.day.bin"
    values = np.fromfile(close_bin, dtype="<f4")
    assert values.tolist() == [2.0, 1.5, 2.5]
