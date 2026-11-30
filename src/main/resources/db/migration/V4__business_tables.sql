-- Business tables, one per verified FineEdge dataset (contracts: docs/finedge-openapi.json).
-- Common audit columns: record_hash (sha-256 of canonical compare fields), batch_run_id, ingested_at, created_at, updated_at.

CREATE TABLE finedge_stock_symbol (          -- GET /api/v1/stock-symbols
    symbol            TEXT PRIMARY KEY,
    nse_code          TEXT,
    bse_code          TEXT,
    name              TEXT,
    consolidated_ind  BOOLEAN,
    record_hash       TEXT NOT NULL,
    batch_run_id      BIGINT,
    ingested_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE finedge_market_holiday (        -- GET /api/v1/holidays-calendar
    trading_date  DATE PRIMARY KEY,
    description   TEXT,
    week_day      TEXT,
    record_hash   TEXT NOT NULL,
    batch_run_id  BIGINT,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE finedge_index_master (          -- GET /api/v1/index/master
    index_symbol         TEXT PRIMARY KEY,
    index_name           TEXT,
    exchange             TEXT,
    index_type           TEXT,
    index_sub_type       TEXT,
    description          TEXT,
    market_cap           NUMERIC(24,4),
    rebalance_frequency  TEXT,
    constituents         JSONB,
    record_hash          TEXT NOT NULL,
    batch_run_id         BIGINT,
    ingested_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE finedge_corporate_action (      -- GET /api/v1/corporate-actions/all
    symbol          TEXT NOT NULL,
    action          TEXT NOT NULL,
    ex_date         DATE NOT NULL,
    subject         TEXT NOT NULL,
    dividend_type   TEXT,
    amount          NUMERIC(20,6),
    adj_amount      NUMERIC(20,6),
    timestamp_unix  BIGINT,
    source_updated_at TIMESTAMPTZ,
    record_hash     TEXT NOT NULL,
    batch_run_id    BIGINT,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT finedge_corporate_action_pk PRIMARY KEY (symbol, action, ex_date, subject)
);
CREATE INDEX finedge_corporate_action_exdate_idx ON finedge_corporate_action (ex_date);

CREATE TABLE finedge_symbol_change (         -- GET /api/v1/symbol-changes
    old_symbol    TEXT NOT NULL,
    new_symbol    TEXT NOT NULL,
    change_date   DATE NOT NULL,
    company_name  TEXT,
    record_hash   TEXT NOT NULL,
    batch_run_id  BIGINT,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT finedge_symbol_change_pk PRIMARY KEY (old_symbol, new_symbol, change_date)
);
CREATE INDEX finedge_symbol_change_date_idx ON finedge_symbol_change (change_date);

CREATE TABLE finedge_name_change (           -- GET /api/v1/name-changes
    symbol        TEXT NOT NULL,
    change_date   DATE NOT NULL,
    old_name      TEXT NOT NULL,
    new_name      TEXT NOT NULL,
    record_hash   TEXT NOT NULL,
    batch_run_id  BIGINT,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT finedge_name_change_pk PRIMARY KEY (symbol, change_date, old_name, new_name)
);
CREATE INDEX finedge_name_change_date_idx ON finedge_name_change (change_date);

CREATE TABLE finedge_daily_quote (           -- GET /api/v2/daily-quotes/{symbol}
    symbol       TEXT NOT NULL,
    quote_date   DATE NOT NULL,
    ticker       TEXT,
    open         NUMERIC(20,6),
    high         NUMERIC(20,6),
    low          NUMERIC(20,6),
    close        NUMERIC(20,6),
    prev_close   NUMERIC(20,6),
    change_pct   NUMERIC(20,6),
    volume       BIGINT,
    record_hash  TEXT NOT NULL,
    batch_run_id BIGINT,
    ingested_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT finedge_daily_quote_pk PRIMARY KEY (symbol, quote_date)
);
CREATE INDEX finedge_daily_quote_date_idx ON finedge_daily_quote (quote_date);

CREATE TABLE finedge_index_price_daily (     -- GET /api/v1/index/market-price/historical
    index_symbol  TEXT NOT NULL,
    quote_date    DATE NOT NULL,
    open_price    NUMERIC(20,6),
    high_price    NUMERIC(20,6),
    low_price     NUMERIC(20,6),
    close_price   NUMERIC(20,6),
    points_change NUMERIC(20,6),
    change_pct    NUMERIC(20,6),
    turnover      NUMERIC(24,6),
    volume        NUMERIC(24,2),
    record_hash   TEXT NOT NULL,
    batch_run_id  BIGINT,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT finedge_index_price_daily_pk PRIMARY KEY (index_symbol, quote_date)
);
CREATE INDEX finedge_index_price_daily_date_idx ON finedge_index_price_daily (quote_date);
