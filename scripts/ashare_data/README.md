# Tushare A-share data pipeline

完整命令和参数说明见 [docs/ashare_data_cli.md](../../docs/ashare_data_cli.md)。

This pipeline uses Tushare Pro as the production data source, stores raw and
derived fields in PostgreSQL, and exports Qlib binary data.

## Source profile

- Market data: Tushare `daily`, unadjusted prices.
- Corporate actions: Tushare `adj_factor`.
- Daily valuation: Tushare `daily_basic`.
- Daily factors: limit prices, suspensions, money flow, margin detail,
  block trades, Northbound top trades and announcement-date company events.
- Company factors: income, balance sheet, cash flow, financial indicators and
  audit opinions, fetched by stock after each disclosure date.
- Market factors: major index daily bars, valuation, index weights and
  Shenwan industry membership.
- Calendar: Tushare `trade_cal`.
- Instruments: Tushare `stock_basic`.
- Markets: Shanghai, Shenzhen and Beijing A-shares.

The full and incremental pipelines use the same source and the same adjustment
profile. Do not append Baostock or Qlib official snapshot data to this dataset.

## Environment

```powershell
conda activate qlib
```

`.env` must contain:

```text
QLIB_DATABASE_URL=postgresql://postgres:password@127.0.0.1:5432/postgres
TUSHARE_TOKEN=your_token
TUSHARE_API_URL=https://api.tushare.pro
TUSHARE_RPM=50
QLIB_DATA_DIR=D:/stock/qlib/data/qlib_data/cn
QLIB_ASHARE_EXPORT_DIR=D:/stock/qlib/data/ashare/export
```

Keep the token only in `.env`; `.env.example` contains placeholders.

## Initialize and check

```powershell
python -m scripts.ashare_data.pipeline init_db
python -m scripts.ashare_data.pipeline status
```

## Full history

```powershell
python -m scripts.ashare_data.pipeline full --start_date 1990-12-19
```

The full pipeline requests one trade date at a time:

```text
daily(trade_date)
adj_factor(trade_date)
daily_basic(trade_date)
```

Each completed date advances `ingest_watermark.full:tushare`. Rerunning `full`
with `--resume True` continues after that date. Use `--resume False` only when
you intentionally want to request existing dates again.

For a small smoke test:

```powershell
python -m scripts.ashare_data.pipeline full `
  --start_date 2026-12-01 `
  --end_date 2026-12-11 `
  --limit_dates 3 `
  --skip_export True
```

`--limit_dates` is test-only: it does not advance the formal full watermark.
It also skips the automatic factor stage. Running the normal full command
afterwards still starts from the requested date.

The full command also initializes factor data unless `--skip_factors True` is
used. Because the 2000-point company interfaces must be fetched stock by stock,
the initial factor backfill can take several hours. Use `--rpm 200` only when
the account's current Tushare permission allows that rate.

## Daily incremental

```powershell
python -m scripts.ashare_data.pipeline incremental
```

Incremental processing rechecks the last five trading days up to
`ingest_watermark.incremental:tushare`, then continues with all later dates.
This repairs partial trading-day responses from Tushare without moving the
watermark backwards. If symbols are inserted into an older rechecked date, the
corresponding Qlib feature cells are repaired after export. A normal trading
day requires about three Tushare API calls for the whole market:

```text
daily(trade_date)
adj_factor(trade_date)
daily_basic(trade_date)
```

New instruments without PostgreSQL history are backfilled individually before
the date-batch update.

After the factor watermarks have been initialized, `incremental` also updates
daily factor datasets. Company financial statements are refreshed only for
stocks whose `disclosure_date.actual_date` falls inside the incremental window.
Use `--skip_factors True` to update only core OHLCV and valuation data.

## Initial factor backfill

Run the three groups separately so a temporary API failure does not hide which
part must be resumed:

```powershell
python -m scripts.ashare_data.pipeline factors `
  --mode daily --start_date 2010-01-01 --rpm 200

python -m scripts.ashare_data.pipeline factors `
  --mode company --start_date 2010-01-01 --rpm 200

python -m scripts.ashare_data.pipeline factors `
  --mode index --start_date 2010-01-01 --rpm 200
```

`--mode daily` covers `stk_limit`, `suspend_d`, `moneyflow`, `margin_detail`,
`block_trade`, `dividend`, `stk_holdertrade`, `pledge_detail`, `share_float`,
`repurchase`, `forecast`, `express`, `top10_holders`,
`top10_floatholders`, `stk_holdernumber` and `hsgt_top10`.

`--mode company` covers `income`, `balancesheet`, `cashflow`,
`fina_indicator` and `fina_audit`. `--mode index` covers `index_classify`,
`index_member_all`, major-index `index_daily`, `index_dailybasic` and
`index_weight`. After refreshing index observations, it also exports the Qlib
files `features/sh000300/` and `instruments/csi300.txt`.

The factor watermarks are stored separately:

```text
factors-daily:tushare
factors-company:tushare
factors-index:tushare
```

Raw observations are stored in `qlib.factor_observation`. Every Tushare row is
preserved in `payload jsonb`; `symbol`, `index_code`, `trade_date`, `ann_date`,
`start_date` and `end_date` are extracted as query keys.

## Qlib export

Both `full` and `incremental` export Qlib binary files by default unless
`--skip_export True` is used.

```text
data/qlib_data/cn/
├── calendars/day.txt
├── instruments/all.txt
├── instruments/csi300.txt
├── features/sh000300/
└── features/<symbol>/*.day.bin
```

`SH000300` is exported as the CSI300 benchmark with daily OHLC, volume, PE/PB
and related index valuation fields. `csi300.txt` is built from historical
monthly `index_weight` snapshots and preserves repeated membership intervals
when a stock is removed and later re-added.

Manual export:

```powershell
python -m scripts.ashare_data.pipeline export --mode update
python -m scripts.ashare_data.pipeline export --mode all
```

The command automatically uses `all` if the target Qlib directory has not been
initialized yet. Stock and index exports are refreshed together.

## Background supervision

For an unattended full import, the supervisor watches the active pipeline and
restarts it from the PostgreSQL watermark if the process exits before completion:

```powershell
Start-Process `
  -FilePath "$env:USERPROFILE\.conda\envs\qlib\python.exe" `
  -ArgumentList @("-m", "scripts.ashare_data.full_supervisor", "run", "--watch_pid", "<pid>") `
  -WorkingDirectory "D:\stock\qlib" `
  -WindowStyle Hidden
```

Logs:

```text
logs/full_tushare_supervisor.log
logs/full_tushare_child.log
```

The supervisor exits only when the full watermark reaches the latest trading
day, all instruments have been exported to Qlib, and `instruments/all.txt`
exists.

## Request rate

Tushare 2000-point accounts can access the interfaces listed above, subject to
their per-interface limits and request quotas. `TUSHARE_RPM=50` is a
conservative global limit. Adjust it only within the limits shown by Tushare
for the account.

## Data fields

PostgreSQL stores:

- Unadjusted OHLC, volume and amount.
- Tushare adjustment factor.
- Derived backward-adjusted OHLC.
- Qlib continuity base and per-instrument watermark.
- PE, PE TTM, PB, PS, PS TTM, dividend yield, share counts and market values.
- Daily limit status, money flow, margin, suspension and corporate events.
- Financial statements, financial indicators and audit opinions.
- Index bars, index valuation, index weights and historical Shenwan membership.
- Qlib `SH000300` benchmark features and historical `csi300` membership.
- Full raw JSONB payloads in `factor_observation`.
- Source and audit timestamps.

Qlib exports standard OHLCV/VWAP/factor fields plus selected valuation fields.
Suspended dates are represented as missing rows in PostgreSQL and become NaN
when `DumpDataAll`/`DumpDataUpdate` align data to the trading calendar.
