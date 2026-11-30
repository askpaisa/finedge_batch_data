INSERT INTO finedge_retry_policy (policy_id) VALUES ('DEFAULT');

INSERT INTO finedge_dataset_config (dataset_id, description, target_table, endpoint_path, history_start_date, lookback_days, window_days, stale_after_hours) VALUES
 ('STOCK_SYMBOLS',     'Stock symbol master (snapshot)',            'finedge_stock_symbol',      '/api/v1/stock-symbols',                        NULL,         0,  30, 72),
 ('HOLIDAYS',          'Exchange holiday calendar (snapshot)',      'finedge_market_holiday',    '/api/v1/holidays-calendar',                    NULL,         0,  30, 24*14),
 ('INDEX_MASTER',      'Index master (snapshot)',                   'finedge_index_master',      '/api/v1/index/master',                         NULL,         0,  30, 72),
 ('CORPORATE_ACTIONS', 'Corporate actions, all symbols',            'finedge_corporate_action',  '/api/v1/corporate-actions/all',                '2018-01-01', 7,  30, 72),
 ('SYMBOL_CHANGES',    'Symbol changes',                            'finedge_symbol_change',     '/api/v1/symbol-changes',                       '2018-01-01', 7,  90, 96),
 ('NAME_CHANGES',      'Company name changes',                      'finedge_name_change',       '/api/v1/name-changes',                         '2018-01-01', 7,  90, 96),
 ('DAILY_QUOTES',      'Adjusted daily prices (v2), per symbol',    'finedge_daily_quote',       '/api/v2/daily-quotes/{symbol}',                '2018-01-01', 7,  365, 72),
 ('INDEX_PRICES',      'Index historical daily prices',             'finedge_index_price_daily', '/api/v1/index/market-price/historical',        '2018-01-01', 7,  365, 72);
-- DAILY_QUOTES: API takes year granularity (from/to years) so partitions are per symbol per calendar year.

INSERT INTO finedge_job_dependency (dataset_id, depends_on_dataset_id, reason) VALUES
 ('DAILY_QUOTES','STOCK_SYMBOLS','Quotes are fetched per symbol; symbols come from the symbol master'),
 ('INDEX_PRICES','INDEX_MASTER','Index prices are fetched per index_symbol; symbols come from index master');

INSERT INTO finedge_job_config (job_id, dataset_id, job_type, default_mode, priority) VALUES
 ('ingest-stock_symbols','STOCK_SYMBOLS','INGESTION','FULL',9),
 ('ingest-holidays','HOLIDAYS','INGESTION','FULL',5),
 ('ingest-index_master','INDEX_MASTER','INGESTION','FULL',9),
 ('ingest-corporate_actions','CORPORATE_ACTIONS','INGESTION','INCREMENTAL',6),
 ('ingest-symbol_changes','SYMBOL_CHANGES','INGESTION','INCREMENTAL',6),
 ('ingest-name_changes','NAME_CHANGES','INGESTION','INCREMENTAL',6),
 ('ingest-daily_quotes','DAILY_QUOTES','INGESTION','INCREMENTAL',7),
 ('ingest-index_prices','INDEX_PRICES','INGESTION','INCREMENTAL',7),
 ('reconcile-stock_symbols','STOCK_SYMBOLS','RECONCILIATION','RECONCILE',3),
 ('reconcile-holidays','HOLIDAYS','RECONCILIATION','RECONCILE',3),
 ('reconcile-index_master','INDEX_MASTER','RECONCILIATION','RECONCILE',3),
 ('reconcile-corporate_actions','CORPORATE_ACTIONS','RECONCILIATION','RECONCILE',3),
 ('reconcile-symbol_changes','SYMBOL_CHANGES','RECONCILIATION','RECONCILE',3),
 ('reconcile-name_changes','NAME_CHANGES','RECONCILIATION','RECONCILE',3),
 ('reconcile-daily_quotes','DAILY_QUOTES','RECONCILIATION','RECONCILE',3),
 ('reconcile-index_prices','INDEX_PRICES','RECONCILIATION','RECONCILE',3);

-- Ingestion schedules (illustrative defaults; source refresh times are NOT documented by FineEdge). Quartz cron, Asia/Kolkata.
INSERT INTO finedge_job_schedule (job_id, cron_expression, mode) VALUES
 ('ingest-stock_symbols',     '0 0 7 * * ?',      'FULL'),
 ('ingest-holidays',          '0 10 7 ? * MON',   'FULL'),
 ('ingest-index_master',      '0 20 7 * * ?',     'FULL'),
 ('ingest-corporate_actions', '0 0 20 * * ?',     'INCREMENTAL'),
 ('ingest-symbol_changes',    '0 15 20 * * ?',    'INCREMENTAL'),
 ('ingest-name_changes',      '0 20 20 * * ?',    'INCREMENTAL'),
 ('ingest-index_prices',      '0 0 22 * * ?',     'INCREMENTAL'),
 ('ingest-daily_quotes',      '0 30 22 * * ?',    'INCREMENTAL');
-- Weekly reconciliation: Sunday 02:00 IST, staggered by 10 min per dataset to avoid bursts.
INSERT INTO finedge_job_schedule (job_id, cron_expression, mode) VALUES
 ('reconcile-stock_symbols',     '0 0 2 ? * SUN',  'RECONCILE'),
 ('reconcile-holidays',          '0 10 2 ? * SUN', 'RECONCILE'),
 ('reconcile-index_master',      '0 20 2 ? * SUN', 'RECONCILE'),
 ('reconcile-corporate_actions', '0 30 2 ? * SUN', 'RECONCILE'),
 ('reconcile-symbol_changes',    '0 40 2 ? * SUN', 'RECONCILE'),
 ('reconcile-name_changes',      '0 50 2 ? * SUN', 'RECONCILE'),
 ('reconcile-index_prices',      '0 0 3 ? * SUN',  'RECONCILE'),
 ('reconcile-daily_quotes',      '0 15 3 ? * SUN', 'RECONCILE');

-- REPORT_ONLY until an operator validates a dataset's repair policy against live data.
INSERT INTO finedge_reconciliation_config (dataset_id, window_days)
SELECT dataset_id, 30 FROM finedge_dataset_config;
UPDATE finedge_reconciliation_config SET detect_extra_records = TRUE WHERE dataset_id IN ('STOCK_SYMBOLS','INDEX_MASTER');  -- full-list snapshot endpoints
UPDATE finedge_reconciliation_config SET window_days = 365 WHERE dataset_id IN ('SYMBOL_CHANGES','NAME_CHANGES');
