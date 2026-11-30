-- ANNOUNCEMENTS_ALL: corporate announcements for all companies, 7-day windows (FineEdge's own limit for this call), same table as ANNOUNCEMENTS.
-- Requested by the owner for a 2-year backfill; not restricted by the ITC/RELIANCE/HDFCBANK allowlist (this feed is all companies by design).
INSERT INTO finedge_dataset_config (dataset_id, description, target_table, endpoint_path, enabled, history_start_date, lookback_days, window_days, stale_after_hours)
VALUES ('ANNOUNCEMENTS_ALL', 'Corporate announcements, all companies (7-day windows)', 'finedge_company_announcement', '/api/v1/corp-announcements', TRUE, '2018-01-01', 2, 7, 48);
INSERT INTO finedge_job_config (job_id, dataset_id, job_type, default_mode, priority) VALUES
 ('ingest-announcements_all', 'ANNOUNCEMENTS_ALL', 'INGESTION', 'INCREMENTAL', 6),
 ('reconcile-announcements_all', 'ANNOUNCEMENTS_ALL', 'RECONCILIATION', 'RECONCILE', 3);
INSERT INTO finedge_job_schedule (job_id, cron_expression, mode) VALUES
 ('ingest-announcements_all', '0 0 * * * ?', 'INCREMENTAL'),        -- every hour, every day (IST): last 2 days (lookback) to today = 1 call/run
 ('reconcile-announcements_all', '0 10 7 ? * SUN', 'RECONCILE');
INSERT INTO finedge_reconciliation_config (dataset_id, window_days, detect_extra_records) VALUES ('ANNOUNCEMENTS_ALL', 30, FALSE);
UPDATE finedge_api_catalog SET notes = coalesce(notes || ' ', '') || 'Also ingested for all companies by ANNOUNCEMENTS_ALL (no symbol; FineEdge limits from_date..to_date to 7 days).'
 WHERE http_method = 'GET' AND endpoint_path = '/api/v1/corp-announcements';
