-- FineEdge operational queries (PostgreSQL). Run in the schema configured by FINEDGE_DB_SCHEMA. Read-only.

-- 1. All configured datasets
SELECT dataset_id, enabled, target_table, endpoint_path, lookback_days, window_days, chunk_size, dq_policy, retry_policy_id, history_start_date FROM finedge_dataset_config ORDER BY dataset_id;

-- 2. All configured batch schedules
SELECT s.job_id, c.job_type, s.cron_expression, s.time_zone, s.enabled, s.mode, s.misfire_policy, s.start_at, s.end_at, s.updated_by, s.updated_at
  FROM finedge_job_schedule s JOIN finedge_job_config c USING (job_id) ORDER BY s.job_id;

-- 3. Next execution time (Quartz persistent store; next_fire_time is epoch millis)
SELECT trigger_name AS job_id, trigger_state, to_timestamp(next_fire_time / 1000) AS next_fire_at, to_timestamp(prev_fire_time / 1000) AS previous_fire_at
  FROM finedge_qrtz_triggers WHERE trigger_group = 'finedge' ORDER BY next_fire_time;

-- 4. Last successful execution per job
SELECT DISTINCT ON (job_id) job_id, run_id, mode, started_at, ended_at, records_written, records_changed
  FROM finedge_ingestion_run WHERE status = 'COMPLETED' ORDER BY job_id, run_id DESC;

-- 5. Currently running jobs (with lease health)
SELECT run_id, job_id, mode, started_at, owner_id, heartbeat_at, lease_expires_at, lease_expires_at < now() AS lease_expired
  FROM finedge_ingestion_run WHERE status = 'RUNNING' ORDER BY started_at;

-- 6. Failed executions (last 7 days)
SELECT run_id, job_id, status, mode, attempt, started_at, ended_at, left(error_summary, 200) AS error
  FROM finedge_ingestion_run WHERE status IN ('FAILED','ABANDONED') AND started_at > now() - interval '7 days' ORDER BY run_id DESC;

-- 7. Pending automatic retries
SELECT retry_id, job_id, failure_category, attempt_count, max_attempts, next_retry_at, status, lock_owner, lease_expires_at, left(last_error, 200) AS last_error
  FROM finedge_retry_queue WHERE status IN ('PENDING','CLAIMED') ORDER BY next_retry_at;

-- 8. Exhausted retries (need a human)
SELECT retry_id, job_id, failure_category, attempt_count, completed_at, left(last_error, 200) AS last_error
  FROM finedge_retry_queue WHERE status = 'EXHAUSTED' ORDER BY completed_at DESC;

-- 9. Last successful checkpoint (incremental watermark + history)
SELECT dataset_id, watermark_date, last_success_at, last_success_run_id FROM finedge_dataset_config ORDER BY dataset_id;
SELECT * FROM finedge_checkpoint_history ORDER BY history_id DESC LIMIT 50;

-- 10. Dataset freshness / stale datasets
SELECT dataset_id, last_success_at, round(EXTRACT(EPOCH FROM now() - last_success_at) / 3600, 1) AS hours_since_success, stale_after_hours,
       (last_success_at IS NULL OR last_success_at < now() - make_interval(hours => stale_after_hours)) AS stale
  FROM finedge_dataset_config WHERE enabled ORDER BY stale DESC, dataset_id;

-- 11. Last reconciliation per dataset
SELECT DISTINCT ON (dataset_id) dataset_id, recon_run_id, status, repair_mode, window_from, window_to, started_at, ended_at,
       partitions_total, partitions_verified, partitions_unverifiable, missing, changed, extra, repaired, repair_failed, unresolved
  FROM finedge_reconciliation_run ORDER BY dataset_id, recon_run_id DESC;

-- 12. Missing-record discrepancies (unresolved)
SELECT discrepancy_id, recon_run_id, dataset_id, business_key, affected_date, severity, repair_status, detected_at
  FROM finedge_reconciliation_discrepancy WHERE difference_type = 'MISSING_IN_DB' AND resolved_at IS NULL ORDER BY detected_at DESC;

-- 13. Value mismatches (unresolved) with the changed columns
SELECT discrepancy_id, recon_run_id, dataset_id, business_key, changed_fields, severity, repair_status, detected_at
  FROM finedge_reconciliation_discrepancy WHERE difference_type = 'VALUE_MISMATCH' AND resolved_at IS NULL ORDER BY detected_at DESC;

-- 14. Automatic (and manual) repairs
SELECT r.repair_id, r.attempted_at, d.dataset_id, d.business_key, d.difference_type, r.outcome, r.verified, r.actor, r.detail
  FROM finedge_reconciliation_repair r JOIN finedge_reconciliation_discrepancy d USING (discrepancy_id) ORDER BY r.repair_id DESC LIMIT 200;

-- 15. All unresolved discrepancies by dataset and type
SELECT dataset_id, difference_type, repair_status, count(*) FROM finedge_reconciliation_discrepancy WHERE resolved_at IS NULL GROUP BY 1,2,3 ORDER BY 1,2,3;

-- 16. Data volume by dataset (exact counts; use pg_class.reltuples for a cheap estimate on very large tables)
SELECT 'STOCK_SYMBOLS' AS dataset, count(*) FROM finedge_stock_symbol UNION ALL SELECT 'HOLIDAYS', count(*) FROM finedge_market_holiday
UNION ALL SELECT 'INDEX_MASTER', count(*) FROM finedge_index_master UNION ALL SELECT 'CORPORATE_ACTIONS', count(*) FROM finedge_corporate_action
UNION ALL SELECT 'SYMBOL_CHANGES', count(*) FROM finedge_symbol_change UNION ALL SELECT 'NAME_CHANGES', count(*) FROM finedge_name_change
UNION ALL SELECT 'DAILY_QUOTES', count(*) FROM finedge_daily_quote UNION ALL SELECT 'INDEX_PRICES', count(*) FROM finedge_index_price_daily;

-- 17. Reconciliation duration
SELECT recon_run_id, dataset_id, status, started_at, ended_at, round(EXTRACT(EPOCH FROM ended_at - started_at)) AS seconds, partitions_total
  FROM finedge_reconciliation_run WHERE ended_at IS NOT NULL ORDER BY recon_run_id DESC LIMIT 100;

-- 18. Ingestion throughput (records/second) per job, last 30 days
SELECT job_id, count(*) AS runs, sum(records_written) AS records,
       round(sum(records_written)::numeric / NULLIF(sum(EXTRACT(EPOCH FROM ended_at - started_at)), 0), 1) AS records_per_second
  FROM finedge_ingestion_run WHERE status = 'COMPLETED' AND job_type = 'INGESTION' AND started_at > now() - interval '30 days' GROUP BY job_id ORDER BY records DESC;

-- Extras -------------------------------------------------------------------------------------------------------
-- API error rate by hour
SELECT date_trunc('hour', requested_at) AS hour, count(*) AS calls, count(*) FILTER (WHERE outcome <> 'SUCCESS') AS not_ok FROM finedge_api_request_log GROUP BY 1 ORDER BY 1 DESC LIMIT 48;
-- Quarantined records
SELECT dataset_id, rule, count(*) FROM finedge_data_quality_issue WHERE severity <> 'INFO' GROUP BY 1,2 ORDER BY 3 DESC;
-- Audit trail
SELECT created_at, actor, action, entity_type, entity_id FROM finedge_audit_log ORDER BY audit_id DESC LIMIT 100;
-- Open alerts
SELECT alert_key, severity, occurrences, first_seen, last_sent_at, left(last_message, 200) FROM finedge_alert_event WHERE resolved_at IS NULL ORDER BY last_sent_at DESC;
