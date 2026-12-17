CREATE SCHEMA IF NOT EXISTS qlib;

CREATE TABLE IF NOT EXISTS qlib.trading_calendar (
    trade_date date PRIMARY KEY,
    is_trading_day boolean NOT NULL,
    source text NOT NULL DEFAULT 'tushare',
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS qlib.instruments (
    symbol varchar(9) PRIMARY KEY,
    code varchar(6) NOT NULL,
    exchange varchar(2) NOT NULL,
    name text,
    security_type smallint,
    status smallint,
    ipo_date date,
    out_date date,
    is_active boolean NOT NULL DEFAULT true,
    source text NOT NULL DEFAULT 'tushare',
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS qlib.daily_bar (
    symbol varchar(9) NOT NULL REFERENCES qlib.instruments(symbol),
    trade_date date NOT NULL,
    raw_open double precision,
    raw_high double precision,
    raw_low double precision,
    raw_close double precision,
    raw_preclose double precision,
    raw_volume bigint,
    raw_amount double precision,
    hfq_open double precision,
    hfq_high double precision,
    hfq_low double precision,
    hfq_close double precision,
    hfq_preclose double precision,
    hfq_ratio double precision,
    turnover_rate double precision,
    pct_chg double precision,
    trade_status smallint,
    is_st smallint,
    adjustment_flag smallint,
    source text NOT NULL DEFAULT 'tushare',
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, trade_date)
);

CREATE TABLE IF NOT EXISTS qlib.daily_valuation (
    symbol varchar(9) NOT NULL,
    trade_date date NOT NULL,
    pe_ttm double precision,
    pb_mrq double precision,
    ps_ttm double precision,
    pcf_ncf_ttm double precision,
    turnover_rate_f double precision,
    volume_ratio double precision,
    pe double precision,
    pb double precision,
    ps double precision,
    dv_ratio double precision,
    dv_ttm double precision,
    total_share double precision,
    float_share double precision,
    free_share double precision,
    total_mv double precision,
    circ_mv double precision,
    limit_status smallint,
    source text NOT NULL DEFAULT 'tushare',
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, trade_date),
    FOREIGN KEY (symbol, trade_date)
        REFERENCES qlib.daily_bar(symbol, trade_date) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS qlib.instrument_sync_state (
    symbol varchar(9) PRIMARY KEY REFERENCES qlib.instruments(symbol) ON DELETE CASCADE,
    last_trade_date date,
    base_hfq_close double precision,
    qlib_last_date date,
    last_success_at timestamptz,
    last_error text,
    rows_ingested bigint NOT NULL DEFAULT 0,
    data_source text,
    base_date date,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS qlib.sync_runs (
    run_id bigserial PRIMARY KEY,
    run_type text NOT NULL,
    source text NOT NULL DEFAULT 'unknown',
    start_date date,
    end_date date,
    status text NOT NULL,
    symbols_total integer NOT NULL DEFAULT 0,
    symbols_ok integer NOT NULL DEFAULT 0,
    symbols_failed integer NOT NULL DEFAULT 0,
    rows_upserted bigint NOT NULL DEFAULT 0,
    data_dir text,
    details jsonb,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz
);

CREATE TABLE IF NOT EXISTS qlib.ingest_watermark (
    dataset text PRIMARY KEY,
    last_trade_date date,
    source text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE qlib.trading_calendar ALTER COLUMN source SET DEFAULT 'tushare';
ALTER TABLE qlib.instruments ALTER COLUMN source SET DEFAULT 'tushare';
ALTER TABLE qlib.daily_bar ALTER COLUMN source SET DEFAULT 'tushare';
ALTER TABLE qlib.daily_valuation ALTER COLUMN source SET DEFAULT 'tushare';

ALTER TABLE qlib.daily_valuation
    ADD COLUMN IF NOT EXISTS turnover_rate_f double precision;
ALTER TABLE qlib.daily_valuation
    ADD COLUMN IF NOT EXISTS volume_ratio double precision;
ALTER TABLE qlib.daily_valuation
    ADD COLUMN IF NOT EXISTS pe double precision;
ALTER TABLE qlib.daily_valuation
    ADD COLUMN IF NOT EXISTS pb double precision;
ALTER TABLE qlib.daily_valuation
    ADD COLUMN IF NOT EXISTS ps double precision;
ALTER TABLE qlib.daily_valuation
    ADD COLUMN IF NOT EXISTS dv_ratio double precision;
ALTER TABLE qlib.daily_valuation
    ADD COLUMN IF NOT EXISTS dv_ttm double precision;
ALTER TABLE qlib.daily_valuation
    ADD COLUMN IF NOT EXISTS total_share double precision;
ALTER TABLE qlib.daily_valuation
    ADD COLUMN IF NOT EXISTS float_share double precision;
ALTER TABLE qlib.daily_valuation
    ADD COLUMN IF NOT EXISTS free_share double precision;
ALTER TABLE qlib.daily_valuation
    ADD COLUMN IF NOT EXISTS total_mv double precision;
ALTER TABLE qlib.daily_valuation
    ADD COLUMN IF NOT EXISTS circ_mv double precision;
ALTER TABLE qlib.daily_valuation
    ADD COLUMN IF NOT EXISTS limit_status smallint;

ALTER TABLE qlib.instrument_sync_state
    ADD COLUMN IF NOT EXISTS data_source text;
ALTER TABLE qlib.instrument_sync_state
    ADD COLUMN IF NOT EXISTS base_date date;
ALTER TABLE qlib.sync_runs
    ADD COLUMN IF NOT EXISTS source text NOT NULL DEFAULT 'unknown';

CREATE INDEX IF NOT EXISTS daily_bar_trade_date_idx
    ON qlib.daily_bar (trade_date);
CREATE INDEX IF NOT EXISTS daily_bar_symbol_trade_date_desc_idx
    ON qlib.daily_bar (symbol, trade_date DESC);
CREATE INDEX IF NOT EXISTS daily_bar_source_symbol_trade_date_idx
    ON qlib.daily_bar (source, symbol, trade_date);
CREATE INDEX IF NOT EXISTS daily_valuation_trade_date_idx
    ON qlib.daily_valuation (trade_date);
CREATE INDEX IF NOT EXISTS instruments_exchange_code_idx
    ON qlib.instruments (exchange, code);

CREATE TABLE IF NOT EXISTS qlib.factor_observation (
    dataset text NOT NULL,
    record_key char(64) NOT NULL,
    symbol varchar(9),
    index_code varchar(20),
    trade_date date,
    ann_date date,
    start_date date,
    end_date date,
    payload jsonb NOT NULL,
    source text NOT NULL DEFAULT 'tushare',
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset, record_key)
);

CREATE INDEX IF NOT EXISTS factor_observation_symbol_date_idx
    ON qlib.factor_observation (dataset, symbol, trade_date DESC);
CREATE INDEX IF NOT EXISTS factor_observation_trade_date_idx
    ON qlib.factor_observation (dataset, trade_date);
CREATE INDEX IF NOT EXISTS factor_observation_ann_date_idx
    ON qlib.factor_observation (dataset, ann_date);
CREATE INDEX IF NOT EXISTS factor_observation_index_code_date_idx
    ON qlib.factor_observation (dataset, (payload->>'index_code'), trade_date);
CREATE INDEX IF NOT EXISTS factor_observation_payload_gin_idx
    ON qlib.factor_observation USING gin (payload);

COMMENT ON TABLE qlib.factor_observation IS
    'Raw Tushare factor and event observations; payload preserves all API fields.';
COMMENT ON COLUMN qlib.factor_observation.dataset IS
    'Tushare API name, such as moneyflow, margin_detail or income.';
COMMENT ON COLUMN qlib.factor_observation.record_key IS
    'Deterministic SHA-256 key generated from dataset and stable identity fields.';
COMMENT ON COLUMN qlib.factor_observation.payload IS
    'Complete Tushare row as JSONB for lossless, schema-flexible factor access.';
