-- Credit ratings and investor presentations get their own tables, same shape as finedge_company_announcement.
CREATE TABLE finedge_credit_rating (
    source TEXT NOT NULL,
    stock_symbol TEXT NOT NULL,
    timestamp_unix BIGINT NOT NULL,
    item_key TEXT NOT NULL,
    nse_code TEXT,
    bse_code TEXT,
    category TEXT,
    description TEXT,
    announcement_date TEXT,
    announced_on DATE,
    pdf_file_link TEXT,
    pdf_file_link_hist TEXT,
    announced_at TIMESTAMPTZ GENERATED ALWAYS AS (to_timestamp(timestamp_unix)) STORED,
    record_hash   TEXT NOT NULL,
    batch_run_id  BIGINT,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT finedge_credit_rating_pk PRIMARY KEY (source, stock_symbol, timestamp_unix, item_key)
);
CREATE INDEX finedge_credit_rating_announced_on_idx ON finedge_credit_rating (announced_on);
CREATE TABLE finedge_investor_presentation (
    source TEXT NOT NULL,
    stock_symbol TEXT NOT NULL,
    timestamp_unix BIGINT NOT NULL,
    item_key TEXT NOT NULL,
    nse_code TEXT,
    bse_code TEXT,
    category TEXT,
    description TEXT,
    announcement_date TEXT,
    announced_on DATE,
    pdf_file_link TEXT,
    pdf_file_link_hist TEXT,
    announced_at TIMESTAMPTZ GENERATED ALWAYS AS (to_timestamp(timestamp_unix)) STORED,
    record_hash   TEXT NOT NULL,
    batch_run_id  BIGINT,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT finedge_investor_presentation_pk PRIMARY KEY (source, stock_symbol, timestamp_unix, item_key)
);
CREATE INDEX finedge_investor_presentation_announced_on_idx ON finedge_investor_presentation (announced_on);

-- Move anything already loaded into the shared table (none in production).
INSERT INTO finedge_credit_rating (source, stock_symbol, timestamp_unix, item_key, nse_code, bse_code, category, description, announcement_date, announced_on, pdf_file_link, pdf_file_link_hist, record_hash, batch_run_id, ingested_at, created_at, updated_at)
SELECT source, stock_symbol, timestamp_unix, item_key, nse_code, bse_code, category, description, announcement_date, announced_on, pdf_file_link, pdf_file_link_hist, record_hash, batch_run_id, ingested_at, created_at, updated_at
  FROM finedge_company_announcement WHERE source = 'CREDIT_RATING';
INSERT INTO finedge_investor_presentation (source, stock_symbol, timestamp_unix, item_key, nse_code, bse_code, category, description, announcement_date, announced_on, pdf_file_link, pdf_file_link_hist, record_hash, batch_run_id, ingested_at, created_at, updated_at)
SELECT source, stock_symbol, timestamp_unix, item_key, nse_code, bse_code, category, description, announcement_date, announced_on, pdf_file_link, pdf_file_link_hist, record_hash, batch_run_id, ingested_at, created_at, updated_at
  FROM finedge_company_announcement WHERE source = 'INVESTOR_PRESENTATION';
DELETE FROM finedge_company_announcement WHERE source IN ('CREDIT_RATING', 'INVESTOR_PRESENTATION');

UPDATE finedge_dataset_config SET target_table = 'finedge_credit_rating' WHERE dataset_id = 'CREDIT_RATINGS';
UPDATE finedge_dataset_config SET target_table = 'finedge_investor_presentation' WHERE dataset_id = 'INVESTOR_PRESENTATIONS';
UPDATE finedge_api_catalog SET target_table = 'finedge_credit_rating' WHERE dataset_id = 'CREDIT_RATINGS';
UPDATE finedge_api_catalog SET target_table = 'finedge_investor_presentation' WHERE dataset_id = 'INVESTOR_PRESENTATIONS';

-- Both load for ALL companies in 7-day windows (FineEdge's limit without a symbol), so no symbol list and no STOCK_SYMBOLS dependency.
-- Responses for windows older than a year are large (FineEdge returns everything up to a year ago; rows outside the window are dropped).
UPDATE finedge_dataset_config SET window_days = 7, symbol_allowlist = NULL, api_timeout_seconds = 120 WHERE dataset_id IN ('CREDIT_RATINGS', 'INVESTOR_PRESENTATIONS');
DELETE FROM finedge_job_dependency WHERE dataset_id IN ('CREDIT_RATINGS', 'INVESTOR_PRESENTATIONS');
