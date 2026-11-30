# Operations runbook

All SQL: [operational-queries.sql](operational-queries.sql). All endpoints need Basic auth; examples assume `A='-u admin:PW -H Content-Type:application/json'; U=https://<host>/api/v1/finedge`.

## 0. First deployment checklist
1. Create a dedicated DB role (migration Job: CREATE on schema; app: DML only). Never reuse an admin credential.
2. Create the secret (`FINEDGE_API_KEY`, DB, management users). Without `FINEDGE_API_KEY` every launch is refused with 503 `NOT_CONFIGURED` and schedules alert.
3. Run the migration Job; confirm `SELECT count(*) FROM finedge_schema_history`.
4. Deploy. Verify `GET $U/datasets`, `GET $U/monitoring/next-executions`.
5. **First authenticated test, manually:** `POST $U/jobs/ingest-stock_symbols/execute` → check `GET $U/executions/<id>` and `SELECT * FROM finedge_api_request_log ORDER BY id DESC LIMIT 5`. Confirm real response shapes, then run `ingest-index_master`, `ingest-holidays`.
6. Confirm the real `quotes_date` format and 404 behaviour with one `DAILY_QUOTES` backfill of a single symbol-year before enabling the daily schedule (dry-run by pausing: `POST $U/jobs/ingest-daily_quotes/pause`).
7. Backfill history (see §6), then leave `REPORT_ONLY` reconciliation running for several weeks before enabling repairs.

## 1. A job failed
`GET $U/monitoring/failed-jobs` → look at `error_summary`, `retry_status`.
| Category | Meaning | Action |
|---|---|---|
| `SOURCE_UNAVAILABLE`, `RATE_LIMITED`, `DATABASE`, `UNEXPECTED`, `POD_LOSS` | retried automatically (5/15/45 min) | wait; check `GET $U/retries?job=<id>` |
| `AUTHENTICATION` | key invalid/expired (not retried) | fix `FINEDGE_API_KEY` secret, restart pods, `POST $U/executions/<id>/restart` |
| `INVALID_SOURCE_SCHEMA` | FineEdge changed a response shape | compare with `docs/finedge-openapi.json`, update the dataset mapper; then restart the execution |
| `DATA_QUALITY` | dataset has `dq_policy=FAIL` and a record was invalid | inspect `finedge_raw_payload`; fix or set `QUARANTINE`; restart |
| `DEPENDENCY` | prerequisite dataset never succeeded | run the prerequisite |
| `CONFIGURATION` | API key missing | set it |
| `NOT_ENTITLED` | FineEdge answered 401 `ER0012`: the key is not licensed for that symbol/resource | remove the symbol from the dataset's allowlist (`PUT $U/datasets/<ID>/config`) or upgrade the FineEdge plan; not retried |

## 2. Retries exhausted (`EXHAUSTED`, alert `RETRY_LIMIT_EXCEEDED`)
1. `GET $U/retries/<id>` → `error_history`, `recovery_log`.
2. Fix the cause (source outage over? credentials? disk/DB?).
3. `POST $U/retries/<id>/retry` – grants exactly **one** more automatic attempt from the committed checkpoints (the same job instance is restarted; nothing is re-loaded that already committed). Or `POST $U/executions/<runId>/restart`. To drop it: `POST $U/retries/<id>/cancel`.

## 3. Pod died / node lost / OOM
Nothing to do normally. Within ~90 s another pod's supervisor marks the run `ABANDONED`, repairs the Spring Batch metadata through `JobRepository`, and queues a restart (`failure_category=POD_LOSS`). Verify: `SELECT * FROM finedge_job_recovery_log ORDER BY id DESC LIMIT 20;`. If a run stays `RUNNING` beyond lease expiry with no supervisor action, check that at least one pod is up and `finedge.recovery.supervisor-interval`. **Do not** manually edit `finedge_batch_*` tables; use `POST $U/executions/<id>/restart`.

## 4. "409 already has a RUNNING execution"
Check `SELECT run_id, owner_id, heartbeat_at, lease_expires_at FROM finedge_ingestion_run WHERE status='RUNNING'`. A live lease = a genuinely running job (stop it with `POST $U/executions/<id>/stop` if needed). An expired lease clears itself within ~1 min via the supervisor.

## 5. Changing a schedule / pausing
`PUT $U/jobs/<id>/schedule`, `POST …/pause`, `POST …/resume` – effective immediately cluster-wide, audited in `finedge_audit_log`. A paused job can still be run manually.

## 6. Historical backfill
1. Ensure `STOCK_SYMBOLS` and `INDEX_MASTER` succeeded. 2. `POST $U/jobs/ingest-corporate_actions/backfill {"fromDate":"2018-01-01","toDate":"<today>"}` (one dataset at a time; backfill pool concurrency is 1). 3. Monitor `GET $U/executions/<id>` (`checkpoints` shows done partitions). 4. Failures resume automatically; to resume manually `POST …/restart`. 5. Backfill never changes the incremental watermark; the daily run continues independently.

## 7. Reconciliation findings
1. `GET $U/reconciliation/summary`; open the run: `GET $U/reconciliation/runs/<id>` – check `status` and `verdict` first. `PARTIAL` = some partitions could not be verified (`unverifiable_partitions`); `FAILED` = did not complete – investigate like §1, nothing is concluded from it.
2. Drill down: `GET …/runs/<id>/discrepancies?type=VALUE_MISMATCH`.
3. Many discrepancies at once usually mean a source or ingestion problem, not many bad rows – check `finedge_api_request_log` and recent runs before repairing. The safety brake (default 20 %) exists for this.
4. Repair: `MANUAL_APPROVAL` → `POST $U/reconciliation/discrepancies/<id>/repair` (re-applies the stored source record, re-reads and verifies). Never deletes: `EXTRA_IN_DB` rows must be investigated and removed manually if truly wrong.
5. Enabling auto repair for a dataset: `PUT $U/reconciliation/config/<DATASET> {"repair_mode":"AUTO_REPAIR_SAFE"}` – only after several clean `REPORT_ONLY` weeks. Enable `detect_extra_records` only after confirming the source returns a *complete* set for the compared scope.

## 8. Rotating the FineEdge key
Update the secret → `kubectl rollout restart deployment/finedge-ingestion` → `POST $U/executions/<id>/restart` for runs that failed with `AUTHENTICATION`.

## 9. Disk/DB maintenance
Prune `finedge_api_request_log` (≈1 row per HTTP attempt) and old `finedge_batch_*` / `finedge_ingestion_run` rows on your retention schedule; keep `finedge_audit_log`. Never truncate `finedge_ingestion_checkpoint` rows of runs that may still be retried.

## 10. Rollback
Migrations are additive. To stop ingestion: scale to 0 or pause schedules. To remove the module entirely: drop objects named `finedge\_%` (tables, then sequences) – nothing outside that prefix is touched by this service.
