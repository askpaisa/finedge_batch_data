# FineEdge Ingestion Platform

Spring Boot 3.5 / Spring Batch 5.2 / Quartz (clustered JDBC) / PostgreSQL service that ingests the [FineEdge Financials API](https://data.finedgeapi.com/swagger/index.html), keeps it restartable and self-healing, and verifies it weekly against the source.

**Every database object this service creates is prefixed `finedge_`** – business, operational, Spring Batch (`finedge_batch_*`), Quartz (`finedge_qrtz_*`), Flyway history (`finedge_schema_history`), indexes, constraints, sequences. A test (`MigrationIT`) fails the build if that ever stops being true.

> **Read [Status & limitations](#status--limitations) before relying on this in production.** The pipeline has been verified end to end against the **live** FineEdge API (ITC, RELIANCE, HDFCBANK) on a throwaway database; the production database has the `finedge_` tables but **no ingested data yet**.

## Contents
1. [Architecture](#architecture) · 2. [Integrated datasets](#integrated-datasets) · 3. [Configuration](#configuration) · 4. [Local development](#local-development) · 5. [Database & migrations](#database--migrations)
6. [Batch execution](#batch-execution) · 7. [Scheduling](#dynamic-scheduling) · 8. [Retry & recovery](#retry-and-recovery) · 9. [Backfill](#historical-backfill) · 10. [Weekly reconciliation](#weekly-reconciliation)
11. [REST API & curl](#rest-api) · 12. [Kubernetes](#kubernetes-deployment) · 13. [Monitoring](#monitoring) · 14. [Troubleshooting](#troubleshooting) · 15. [Status & limitations](#status--limitations)

Related: [Runbook](docs/RUNBOOK.md) · [Operational SQL](docs/operational-queries.sql) · [OpenAPI snapshot](docs/finedge-openapi.json) · [Env template](.env.example)

## Architecture

```
 Quartz (clustered, JDBC store finedge_qrtz_*)      REST /api/v1/finedge  (Basic auth, role based)
        │ fires exactly once cluster-wide                 │ manual execute / backfill / schedule edits
        ▼                                                 ▼
   JobTriggerService ───────────────►  RunService  ◄── RecoveryService (retry queue dispatcher)
                                         │  1. enabled? dependencies done? API key set?
                                         │  2. INSERT finedge_ingestion_run  (unique partial index ⇒ ONE running run per job)
                                         │  3. bounded pool: ingestion | backfill | recovery | reconciliation
                                         ▼
                              Spring Batch job (finedge_batch_* metadata)
   ingestion:  PartitionReader ─► RowProcessor ─► UpsertWriter ──► FinalizeTasklet
               (fetch 1 partition)  (normalise,    (batch UPSERT +    (advance watermark,
                skips DONE ones)     hash, DQ)       checkpoint, ONE tx)  FULL/INCREMENTAL only)
   reconcile:  one tasklet call per partition: fetch source ─► read DB ─► compare ─► classify ─► repair ─► persist
                                         │
              HTTP client: global rate limiter, retry 429/5xx/timeouts, Retry-After, backoff+jitter
   Heartbeat (lease on run rows) ─► AbandonedRunSupervisor (pod loss) ─► finedge_retry_queue (FOR UPDATE SKIP LOCKED + lease)
```

Package layout (`com.valuepicker.finedge`): `client` (HTTP, rate limit, retry) · `dataset` (dataset definitions, normaliser/hasher) · `batch` (reader/processor/writer/jobs/run service) · `scheduler` (Quartz) · `recovery` (queue, dispatcher, supervisor, heartbeat, shutdown) · `reconciliation` · `persistence` · `monitoring` (alerts, metrics) · `audit` · `api` · `security` · `config` · `exception`.

**Key design decisions**
* **Partitions are the unit of fetch, checkpoint and reconciliation** (FineEdge has no pagination; see the spec). A partition is one snapshot, one date window, one symbol-year, or one index window. Chunks never span partitions (`PartitionAwareCompletionPolicy`), so a failure in partition N+1 cannot roll back committed partition N.
* **Checkpoints can't get ahead of data**: the partition checkpoint is written in the same transaction as the rows. The incremental watermark moves only in a final step after every partition committed, and only for `FULL`/`INCREMENTAL` runs – `BACKFILL` and reconciliation repair never touch it.
* **Restart = same Spring Batch job instance**: identifying parameters (`dataset, mode, from, to, runKey`) are fixed when the run is created and replayed verbatim on every retry, so Spring Batch restarts the failed instance and the reader skips partitions already `DONE` for that `runKey`.
* **Idempotency**: `INSERT … ON CONFLICT (business key) DO UPDATE … WHERE record_hash IS DISTINCT FROM EXCLUDED.record_hash`, JDBC-batched. Unchanged rows are not rewritten.
* **Hashing** is canonical (decimals compared numerically after scaling to the column scale, ISO dates, sorted JSON keys, null ≠ empty-is-same-as-blank text) and is shared by ingestion and reconciliation. Reconciliation recomputes the hash from the *actual DB column values*, not the stored `record_hash`, so manual edits and corruption are detected.

## Integrated datasets

Verified against `https://data.finedgeapi.com/swagger/doc.json` (OpenAPI 2.0, 68 operations, auth = `token` query parameter). **All 45 standard (non-enterprise) data operations have a dataset**; a test (`SpecCoverageTest`) fails the build if the spec and the code ever disagree. All 68 operations are catalogued in `finedge_api_catalog` (`tools/gen_catalog.py` + `tools/gen_v8.py`).

| Group | Datasets (endpoint → table) |
|---|---|
| Reference | `STOCK_SYMBOLS` stock-symbols → `finedge_stock_symbol` · `HOLIDAYS` → `finedge_market_holiday` · `INDEX_MASTER` → `finedge_index_master` |
| Company profile & lists | `COMPANY_PROFILE` → `finedge_company_profile` · `DIVIDENDS` → `finedge_dividend` · `COMPANY_REPORTS` → `finedge_company_report` · `PEERS` (4 groups) → `finedge_peer` · `STOCK_SEARCH` → `finedge_sector_member` |
| Prices | `DAILY_QUOTES` (v2) → `finedge_daily_quote` · `DAILY_QUOTES_V1` → `finedge_daily_quote_v1` · `DAILY_PRICE_RATIOS` → `finedge_price_ratio_daily` · `LIVE_QUOTE_V1/V2` → `finedge_live_quote` (point-in-time snapshots) |
| Corporate events | `CORPORATE_ACTIONS` (all symbols) → `finedge_corporate_action` · `SYMBOL_CHANGES` · `NAME_CHANGES` · `CORP_ACTION_EVENT` (split/bonus/rights per company) |
| Announcements | `ANNOUNCEMENTS` (per company), `ANNOUNCEMENTS_ALL` (all companies, 7-day windows), `CREDIT_RATINGS`, `INVESTOR_TRANSCRIPTS`, `INVESTOR_PRESENTATIONS`. `CREDIT_RATINGS` → `finedge_credit_rating`, `INVESTOR_PRESENTATIONS` → `finedge_investor_presentation`, the rest → `finedge_company_announcement` (`source` column; the two announcement datasets share keys, so they never duplicate) |
| Financial documents (JSONB) | `FINANCIALS` (24 valid statement-type × code × period variants) · `BASIC_FINANCIALS` · `FINANCIAL_METRICS` · `RATIOS` · `ANNUAL_PRICE_RATIOS` · `SEGMENT_REVENUE` · `NOTES` → `finedge_company_document` |
| Shareholding (JSONB) | `SH_PATTERN` · `SH_SUMMARY` · `SH_DISTRIBUTION` · `SH_OWNERSHIP_CURRENT` · `SH_OWNERSHIP_HISTORY` · `SH_BENEFICIAL_OWNERS` · `SH_DECLARATION` → `finedge_company_document` |
| Index | `INDEX_PRICES` (historical) · `INDEX_VALUATION` · `INDEX_PRICE_RETURNS` · `INDEX_DAILY_FEED` |
| **Built from the spec only – the current key is not licensed (HTTP 401 `ER013`/`ER017`), unverified live** | `IPO_CALENDAR`, `RESULTS_CALENDAR`, `DATA_REFRESH` (refreshed-stocks), `COMMODITY_LIST`, `COMMODITY_PRICE`, `COMMODITY_PCT_CHANGE` |

Why a JSONB document table for the financial/shareholding views: their line items differ by company type (a bank has no inventory, FMCG has segments) and run to hundreds of volatile fields; a fixed schema would be invented. They are keyed `(symbol, dataset_id, variant, doc_key)` where `variant` carries the request parameters (e.g. `s|pl|quarterly`) and `doc_key` the period (`period_end`, `header`, …), so every period is its own row and a restatement is an in-place UPSERT. Canonical JSON (sorted keys, numbers as plain stripped decimals) makes source and database hash identically. The 22 `/enterprise/*` operations are `BLOCKED_ENTERPRISE`.

### Scope & entitlement (verified live, 2026-11-06)
The API key in use is entitled to a few sample companies only. Any other symbol answers `401 ER0012 - user not authorized to view this content` (a bad token answers `401 ER006`), while list/master endpoints work for everyone. The client therefore maps `ER0012` to `NOT_ENTITLED` (permanent, not retried, no false "credentials invalid" alarm) and `ER006` to `AUTHENTICATION`.

Per the owner's instruction only **ITC, RELIANCE and HDFCBANK** are used. Migration V7 sets `finedge_dataset_config.symbol_allowlist = 'ITC,RELIANCE,HDFCBANK'` for `STOCK_SYMBOLS` (the 5,826-row master is filtered to those rows) and `DAILY_QUOTES`; V8 gives every per-company dataset the same allowlist (their partitions are derived from the filtered symbol master). V7/V8 **disable** the datasets that are not scoped to those companies: the all-market feeds (`CORPORATE_ACTIONS`, `SYMBOL_CHANGES`, `NAME_CHANGES`), the index datasets (`INDEX_MASTER`, `INDEX_PRICES`, `INDEX_VALUATION`, `INDEX_PRICE_RETURNS`, `INDEX_DAILY_FEED`), `STOCK_SEARCH` (returns other companies' symbols) and the six not-licensed endpoints. They are built and were run live on a throwaway database; enable any with `PUT /datasets/{id}/config {"enabled":true}`. `HOLIDAYS` (exchange calendar) stays on. Change scope with `PUT /datasets/{id}/config` (role ADMIN, audited), e.g. `{"symbolAllowlist":["ITC"]}` or `{"enabled":true}`. An allowlisted symbol missing from the source is recorded as a data-quality error.

Live-verified API facts: `quotes_date` is ISO `yyyy-MM-dd`; corporate-actions `ex_date` is `dd-MMM-yyyy`; corporate actions reject windows over 30 days (HTTP 400; partitions are capped at 30); announcements, symbol/name changes, index history accept multi-year windows; the API sends no rate-limit headers; the account limit is **300 calls/minute** (owner-confirmed) and ~1,000 calls at ≤5 req/s produced no 429. Entitlement errors: `ER0012` symbol not licensed, `ER013` endpoint not licensed, `ER017` premium-only (all → `NOT_ENTITLED`, permanent); `ER006` invalid token. Invalid statement combinations (`pl+ytd`, `bs+ttm`, `cf+ttm`) are rejected by the API and never requested. Quirks handled: indexes without data answer `200 {"rows": null}` (= empty); ~10 indexes in `price-returns` have `dates: null` (skipped, no content); the top-level `quarter` of `ownership-current` is different on successive calls and is **not stored**; some list endpoints repeat identical rows (e.g. 967 name changes → 718 distinct keys) – identical duplicates collapse on the business key.

## Configuration

Precedence (highest first): **PostgreSQL per-dataset/job rows** (`finedge_dataset_config`, `finedge_retry_policy`, `finedge_reconciliation_config`, `finedge_job_schedule`) → **environment variables** → defaults in `application.yml`. Environment defaults for the `DEFAULT` retry policy are applied at startup *only until an operator edits it through the API* (`customized=true`). See [.env.example](.env.example) for every variable. Invalid values fail startup (`@Validated` properties).

**Rate limit:** FineEdge allows 300 calls/minute per account. `ClusterRateLimiter` enforces it across *all pods and jobs* through one PostgreSQL row (`finedge_rate_limiter`): every call claims the next free slot, slots are ≥ 60/(300×0.5) = 400 ms apart (**150 calls/min by default**: live testing saw HTTP 429 at ~145 calls in a minute – below the stated 300 – so either FineEdge counts its window differently or the key is shared with another caller; raise `FINEDGE_API_RATE_LIMIT_HEADROOM` only after measuring), so no 60-second window – even across a minute boundary – can exceed the budget regardless of replica count. A 429 pauses every worker in every pod for the same backoff as the failing call. If the database is unreachable it degrades to a per-pod limiter (`FINEDGE_API_REQUESTS_PER_SECOND`, default 1/s), never to "unlimited". Verified live: two app instances running three jobs at once issued 153 calls in 61 s = exactly 150/min, all HTTP 200. (An earlier version let calls through early because `LockSupport.parkNanos` can return before the deadline; waiting now loops to the real deadline and an interrupt cancels the call.) Any *other* client using the same key (a script, a colleague) shares the account budget but not this limiter – hence the headroom.

Key variables: `FINEDGE_API_KEY`, `FINEDGE_API_BASE_URL`, `FINEDGE_DB_{HOST,PORT,NAME,USER,PASSWORD,SSLMODE,SCHEMA}`, `FINEDGE_ENVIRONMENT`, `FINEDGE_MIGRATE_CONFIRMED`, `FINEDGE_FLYWAY_ENABLED`, `FINEDGE_SCHEDULER_ENABLED`, `FINEDGE_API_REQUESTS_PER_SECOND`, `FINEDGE_SECURITY_USERS_<n>_{USERNAME,PASSWORDHASH,ROLES}`.

## Local development

Requirements: JDK 17+ (21 in the Docker image), Maven 3.9, PostgreSQL 14+ (16/17 tested; 17.5 used in testing). Docker is optional (Testcontainers fallback).

```bash
cp .env.example .env            # fill in; .env is git-ignored
# throwaway database – NEVER point development at a shared/production database
createdb finedge_dev
export FINEDGE_DB_HOST=127.0.0.1 FINEDGE_DB_NAME=finedge_dev FINEDGE_DB_USER=$USER FINEDGE_DB_SSLMODE=disable
export FINEDGE_SECURITY_USERS_0_USERNAME=admin FINEDGE_SECURITY_USERS_0_ROLES=ADMIN
export FINEDGE_SECURITY_USERS_0_PASSWORDHASH="$(htpasswd -bnBC 10 '' 'change-me' | tr -d ':\n')"
mvn spring-boot:run -Dspring-boot.run.profiles=local          # Flyway migrates on startup
```

Tests: `mvn test` runs unit tests and integration tests. Integration tests need PostgreSQL: either set `FINEDGE_TEST_JDBC_URL=jdbc:postgresql://host:port/db` (+ `FINEDGE_TEST_DB_USER`, `FINEDGE_TEST_DB_PASSWORD`; each run uses and drops its own schema) or run Docker for Testcontainers. FineEdge is always mocked (OkHttp MockWebServer) – tests never call the real API.

## Database & migrations

Flyway (`src/main/resources/db/migration`), history table `finedge_schema_history`, `baseline-on-migrate` (target schema may already contain unrelated tables), `clean` disabled.

| Migration | Content |
|---|---|
| V1 | operational tables (`finedge_api_catalog`, `_dataset_config`, `_job_config`, `_job_schedule`, `_job_dependency`, `_ingestion_run`, `_ingestion_checkpoint`, `_checkpoint_history`, `_api_request_log`, `_ingestion_error`, `_retry_policy`, `_retry_queue`, `_job_recovery_log`, `_reconciliation_*`, `_data_quality_issue`, `_raw_payload`, `_audit_log`, `_alert_event`) |
| V2 | Spring Batch 5.2.6 metadata as `finedge_batch_*` (+ 3 prefixed sequences) – derived from the framework's own schema; `spring.batch.jdbc.table-prefix=finedge_batch_`, `initialize-schema=never` |
| V3 | Quartz 2.5.2 as `finedge_qrtz_*` (vendor `DROP` statements and trailing `COMMIT` removed); `org.quartz.jobStore.tablePrefix=finedge_qrtz_`, `isClustered=true` |
| V4 | business tables (NUMERIC for amounts, DATE for dates, TIMESTAMPTZ audit columns, `record_hash`, `batch_run_id`) |
| V5 | API catalog seed (generated) · V6 dataset/job/schedule/dependency/reconciliation seed · V7 symbol allowlist/scope · V8 the other 37 operations (19 tables + seeds) · V9 `finedge_rate_limiter` (cluster-wide API budget) |

Production safety: with `FINEDGE_ENVIRONMENT=production` Flyway refuses to run unless `FINEDGE_MIGRATE_CONFIRMED=true`. In Kubernetes migrations run once in a dedicated Job (`SPRING_PROFILES_ACTIVE=migrate`, exits after migrating); application pods run with `FINEDGE_FLYWAY_ENABLED=false` so replicas never race on DDL. Use a dedicated role (CREATE on the schema for the migration Job; DML only for the app).

## Batch execution

Job launches are race-safe: Spring Batch creates job instances at `SERIALIZABLE` by default, which made simultaneous launches (several schedules at 23:00, or two pods) fail with "could not serialize access" on PostgreSQL. Instance creation now uses `READ_COMMITTED` (the unique `(job_name, job_key)` constraint still prevents duplicates) and any remaining concurrency failure is retried (`ConcurrentLaunchIT`).

Modes: `FULL`, `INCREMENTAL`, `BACKFILL` (date range), `RECONCILE`. Window rules are resolved **once at launch** and stored in the run's parameters:
* `INCREMENTAL` (date-ranged datasets): `[watermark − lookback_days, today]`; **with no watermark yet: `[today − lookback_days, today]`** – initial history is always an explicit `BACKFILL`.
* `FULL`: snapshot datasets reload everything; date-ranged ones load `[history_start_date, today]`.
* Per-dataset knobs (`finedge_dataset_config`): `chunk_size`, `window_days`, `lookback_days`, `api_timeout_seconds`, `db_timeout_seconds`, `dq_policy` (`QUARANTINE` | `FAIL`), `stale_after_hours`, `retry_policy_id`. Per-job (`finedge_job_config`): `enabled`, `priority`, `max_duration_seconds`.
* Invalid records: `QUARANTINE` stores the raw payload in `finedge_raw_payload` + an issue row and the run completes with `records_rejected > 0`; `FAIL` fails the run (non-retryable). Records are never silently dropped.
* Dependencies (`finedge_job_dependency`): a dependent job refuses to start until its prerequisite has succeeded at least once; a *scheduled* dependent job waits in the durable retry queue (5,10,20,30,60 min). Cycles are rejected at startup.

## Dynamic scheduling

`finedge_job_schedule` is the source of truth; Quartz executes it. `PUT /jobs/{id}/schedule` updates the row and the Quartz trigger immediately; every replica sees it through the shared store. Supports cron (Quartz syntax), time zone (default `Asia/Kolkata`), `enabled` (pause = trigger removed, definition kept), `startAt/endAt`, mode, misfire policy (`FIRE_ONCE_NOW` | `DO_NOTHING` | `IGNORE`), priority (job config). A scheduled trigger that finds the job still running is skipped (non-overlap, enforced by a DB unique index, not just by Quartz). Seeded schedules are *illustrative* (FineEdge does not publish refresh times); weekly reconciliation is seeded Sunday 02:00–03:15 IST, staggered per dataset.

## Retry and recovery

| Layer | Handles | Behaviour |
|---|---|---|
| 1. HTTP | 429, 500, 502, 503, 504, connect/read timeouts, DNS/reset, truncated/invalid JSON | 5 attempts (incl. first), 10 s × 2ⁿ, cap 120 s, ±20 % jitter, honours `Retry-After`, global rate limiter shared by all workers, a 429 pushes the whole bucket back. 400/401/403/404 are never retried. FineEdge uses a static API key, so there is no token refresh. |
| 2. Step | transient DB errors (`TransientDataAccessException`, connection loss) | Spring Batch fault-tolerant step, retry limit from `finedge_retry_policy`, chunk rollback, no record skipping. |
| 3. Execution | anything that still fails the run | row in `finedge_retry_queue` (delays 5/15/45 min, 3 attempts, per-dataset). Dispatcher claims with `FOR UPDATE SKIP LOCKED` + lease; leases are extended by the heartbeat; abandoned claims are re-claimed. Restarts the **same** job instance. On exhaustion: status `EXHAUSTED`, full error history, `RETRY_LIMIT_EXCEEDED` alert, metric; admin can `POST /retries/{id}/retry` (exactly one more attempt) or `/cancel`. |

**Pod loss** (OOM, eviction, node failure, SIGKILL): every pod heartbeats a lease on its `RUNNING` run rows (15 s / 90 s). Any pod's supervisor atomically claims runs whose lease expired (`RUNNING → ABANDONED`, one winner), flips the stale `STARTED` Spring Batch job/step executions to `FAILED` **through `JobRepository`** (never raw SQL), and queues a restart. Runs with a live lease are never touched, so a new pod starting does not fail other pods' work. **SIGTERM**: the shutdown coordinator asks local runs to stop after the current chunk (STOPPED is restartable) and the queue resumes them elsewhere; runs that can't stop in time fall back to lease expiry. User `stop` is *not* auto-resumed.

Not retried automatically (alert immediately): authentication failures, bad requests, unexpected response schema, data-quality `FAIL`, configuration errors.

## Historical backfill

**All-company corporate announcements:** `tools/backfill_announcements.sh [FROM] [TO]` (defaults: last 2 years → today) starts `ingest-announcements_all` as a backfill and prints progress. FineEdge only accepts `from_date`..`to_date` up to 7 days apart (HTTP 400 otherwise), so the range runs as consecutive 7-day windows (~105 calls for 2 years, ~1 minute at 150 calls/min); each window commits on its own and a failed run resumes where it stopped. **FineEdge keeps only one year of announcements** (verified 2026-11-30: every window before 2025-11-30 returns HTTP 200 with zero rows, also per company), so a 2-year request loads one year and the older windows are recorded as empty. Because the source is a rolling year, keep the hourly `ingest-announcements_all` schedule running (every hour, every day; each run re-reads the last 2 days = 1 call) – once FineEdge drops a day, the copy in `finedge_company_announcement` is the only one (reconciliation never deletes; older windows reconcile as UNVERIFIABLE).


`POST /api/v1/finedge/jobs/{jobId}/backfill {"fromDate":"2021-01-01","toDate":"2026-10-31","mode":"BACKFILL"}` – only for date-ranged datasets (snapshot endpoints have no date filter → HTTP 400). Partitioned (window / symbol-year), own concurrency pool, own checkpoints per `runKey`, restartable via the retry queue or `POST /executions/{id}/restart`, cancellable via `POST /executions/{id}/stop`, never moves the incremental watermark. Run `STOCK_SYMBOLS` / `INDEX_MASTER` first (dependencies). Budget calls at 150/min: DAILY_QUOTES = symbols × years requests (3 companies × 9 years = 27 calls ≈ 11 s; the whole 5,826-symbol master would be ≈ 52 000 calls ≈ 5.8 h).

## Weekly reconciliation

Job `reconcile-<dataset>`, default **Sunday 02:00 Asia/Kolkata** (staggered), editable like any schedule; also manual (`POST /reconciliation/execute`), per dataset, date range, full history. Same retry/recovery framework as ingestion; progress is stored per partition so a retry resumes where it stopped.

Per partition: fetch source → normalise/validate → read the DB scope → compare by business key and canonical hash → classify → (optionally) repair → persist results atomically.

| Type | Meaning | Repair |
|---|---|---|
| `MISSING_IN_DB` | in source, not in DB | upsert via the ingestion writer, then re-read and verify |
| `VALUE_MISMATCH` | key present, content differs (`changed_fields` lists columns) | forced upsert (even if the stored hash lies), re-read, verify |
| `EXTRA_IN_DB` | in DB, not in source | **never deleted**; only reported when `detect_extra_records=true` (source proven complete) |
| `DUPLICATE_IN_DB`, `INVALID_SOURCE`, `INVALID_TARGET` | integrity problems | reported, not auto-repaired |
| partition `UNVERIFIABLE` | source 404, or empty source vs non-empty DB | nothing inferred, run ends `PARTIAL` |

Run status: `COMPLETED` only if every partition was verified; `PARTIAL` if any partition was unverifiable; `FAILED` if execution failed (including retries exhausted). The report endpoint returns an explicit `verdict` (`VERIFIED_NO_OUTSTANDING_DISCREPANCIES`, `VERIFIED_WITH_UNRESOLVED_DISCREPANCIES`, `NOT_VERIFIED_<status>`) – an incomplete run never reports zero discrepancies.

**Repair modes** (`PUT /reconciliation/config/{dataset}`, role `RECON_REPAIR`, audited): `REPORT_ONLY` (default everywhere) · `MANUAL_APPROVAL` (eligible items become `PENDING_APPROVAL`; `POST /reconciliation/discrepancies/{id}/repair`) · `AUTO_REPAIR_SAFE` (repairs missing/mismatched records only; **safety brake**: if more than `auto_repair_max_ratio` (default 20 %) of a partition differs, nothing is auto-repaired, items are `SKIPPED`, and a `HIGH_DISCREPANCY_COUNT` alert fires). Recommended rollout: observe `REPORT_ONLY` for several weeks against live data → `MANUAL_APPROVAL` → `AUTO_REPAIR_SAFE`.

## REST API

Base `/api/v1/finedge`, HTTP Basic, JSON, OpenAPI at `/v3/api-docs` and `/swagger-ui.html` (auth required). Roles: `MONITOR` (all GET), `JOB_EXECUTE` (execute/stop/restart/retries/reconciliation execute), `SCHEDULE_ADMIN` (schedule/pause/resume), `BACKFILL`, `RECON_REPAIR` (repair + repair-mode config), `ADMIN` (everything, retry policies). Errors share one body (`timestamp,status,error,message,path,correlationId`) with no stack traces; `X-Correlation-Id` is propagated. Lists are paginated (`page`, `size ≤ 200`). Manual runs return `202` + `executionId` immediately.

| Area | Endpoints |
|---|---|
| Jobs | `GET /jobs`, `GET /jobs/{id}`, `POST /jobs/{id}/execute`, `/pause`, `/resume`, `PUT /jobs/{id}/schedule`, `POST /jobs/{id}/backfill`, `GET /jobs/{id}/executions` |
| Executions | `GET /executions`, `GET /executions/{id}`, `POST /executions/{id}/stop`, `/restart` |
| Recovery | `GET /retries`, `GET /retries/{id}`, `POST /retries/{id}/retry`, `/cancel`, `GET /recovery/summary`, `PUT /retry-policies/{id}` |
| Reconciliation | `GET /reconciliation/config`, `PUT /reconciliation/config/{dataset}`, `POST /reconciliation/execute`, `GET /reconciliation/runs`, `/runs/{id}`, `/runs/{id}/discrepancies`, `POST /reconciliation/discrepancies/{id}/repair`, `GET /reconciliation/summary` |
| Monitoring | `GET /datasets`, `/datasets/{id}/freshness`, `/monitoring/summary`, `/monitoring/failed-jobs`, `/monitoring/next-executions` |

```bash
A='-u admin:PASSWORD -H Content-Type:application/json'; U=http://localhost:8080/api/v1/finedge
curl -s $A "$U/jobs?type=ingestion&size=20"                                           # list jobs
curl -s $A -X POST "$U/jobs/ingest-corporate_actions/execute" -d '{"mode":"INCREMENTAL"}'   # trigger -> 202 {executionId}
curl -s $A -X PUT  "$U/jobs/ingest-daily_quotes/schedule" -d '{"cronExpression":"0 0 21 * * ?","timeZone":"Asia/Kolkata"}'
curl -s $A -X POST "$U/jobs/ingest-daily_quotes/pause";  curl -s $A -X POST "$U/jobs/ingest-daily_quotes/resume"
curl -s $A -X POST "$U/jobs/ingest-daily_quotes/backfill" -d '{"fromDate":"2021-01-01","toDate":"2026-10-31","mode":"BACKFILL"}'
curl -s $A "$U/monitoring/failed-jobs"                                                # failures
curl -s $A "$U/retries?status=exhausted";  curl -s $A -X POST "$U/retries/42/retry"    # retries
curl -s $A -X POST "$U/reconciliation/execute" -d '{"datasetId":"DAILY_QUOTES","windowDays":30}'
curl -s $A "$U/reconciliation/runs/7";  curl -s $A "$U/reconciliation/runs/7/discrepancies?type=MISSING_IN_DB"
curl -s $A -X PUT  "$U/reconciliation/config/DAILY_QUOTES" -d '{"repair_mode":"MANUAL_APPROVAL"}'
curl -s $A -X POST "$U/reconciliation/discrepancies/123/repair"
```

## Batch server deployment (systemd)

**Limiting an instance to some datasets:** `FINEDGE_ENABLED_DATASETS=ANNOUNCEMENTS_ALL` (comma-separated ids) makes this instance schedule and run only those datasets; any other job is refused (409), never scheduled, and leftover retries for it are cancelled. The batch-server env generator sets exactly this by default. Empty = all datasets enabled in `finedge_dataset_config`.

Runs as one long-lived service; its own Quartz scheduler fires every job (e.g. all-company announcements **every hour**, daily datasets nightly, reconciliation on Sundays), and retries/recovery run inside it, so no cron is needed. Files: `deploy/batch-server/` (`finedge.service`, `finedge.env.example`, `install.sh`). Needs Linux + systemd + Java 17+.

```bash
scp target/finedge-ingestion-1.0.0.jar deploy/batch-server/* batch-server:/tmp/finedge/
ssh batch-server
cd /tmp/finedge
sudo ./install.sh finedge-ingestion-1.0.0.jar             # first run creates /etc/finedge/finedge.env and stops
sudo nano /etc/finedge/finedge.env                        # DB + API key + admin hash (single-quote values containing $)
sudo ./install.sh --migrate finedge-ingestion-1.0.0.jar   # applies pending finedge_ migrations once, then starts the service
curl -s http://127.0.0.1:8080/actuator/health/readiness   # {"status":"UP"}
FINEDGE_USER=admin FINEDGE_PASSWORD=... ./backfill_announcements.sh   # one-off history load (FineEdge keeps 1 year)
journalctl -u finedge -f                                  # JSON logs
```
**Or build on the server itself** (needs only a JDK 17+; `./mvnw` fetches Maven): get the source there (`git clone`, or `rsync -a --exclude target --exclude .env ./ batch-server:~/finedge_batch_data/`), then `sudo deploy/batch-server/build-and-install.sh --migrate` (first time) or `sudo deploy/batch-server/build-and-install.sh` (upgrades). `RUN_TESTS=1` runs the test suite first (needs a throwaway PostgreSQL in `FINEDGE_TEST_JDBC_URL`).

The management API listens on 127.0.0.1 only; use `ssh -L 8080:127.0.0.1:8080 batch-server` to reach it from your machine. Upgrades: copy the new jar and re-run `install.sh` (with `--migrate` when the release adds migrations). `systemctl stop finedge` stops jobs after their current chunk; they resume from checkpoints on start. Running a second instance elsewhere is safe (clustered scheduler, shared rate limit), but one is enough.

### Sync into `stock_corporate_announcement`
With `FINEDGE_SYNC_ANNOUNCEMENTS=true` the hourly announcement job has a last step (`sync-to-stock-announcement`) that copies new NSE announcements into `public.stock_corporate_announcement`. Duplicate rules are in `src/main/resources/sql/sync_announcements.sql`; only announcements at least 2 days old and within `FINEDGE_SYNC_LOOKBACK_DAYS` (default 10) are taken. To load older history once, set it to 400 for one run, then remove it. Copied rows have `seq_id` starting `FE-`.

### Upcoming corporate actions
Scheduled `CORPORATE_ACTIONS` runs also load ex-dates up to 60 days ahead, and remove upcoming entries FineEdge no longer lists.

### Sync into `index_stock_mapping`
With `FINEDGE_SYNC_INDEX_STOCKS=true` the daily `INDEX_MASTER` job (07:20 IST) has a last step that updates `public.index_stock_mapping` for indexes that already exist in `nifty_index_master` (matched by name): new members are inserted, departed members are deleted. No index or stock is created. An index is skipped if FineEdge returns less than half its current size.

## Kubernetes deployment

Manifests in `deploy/k8s/` (client-side dry-run validated; **not applied to a cluster, image not built here** – see limitations).

```bash
docker build -t registry.digitalocean.com/<registry>/finedge-ingestion:<tag> . && docker push …      # CI should run `mvn verify` first
kubectl apply -f deploy/k8s/00-namespace-config.yaml
kubectl -n finedge create secret generic finedge-secrets --from-literal=… # see deploy/k8s/10-secret.template.yaml (never commit values)
kubectl apply -f deploy/k8s/20-migrate-job.yaml && kubectl -n finedge wait --for=condition=complete job/finedge-migrate --timeout=300s
kubectl apply -f deploy/k8s/30-deployment.yaml
```
Scaling: `replicas` scales scheduling capacity/availability (Quartz cluster, DB-coordinated leases and claims – no leader election). Throughput is controlled separately by `FINEDGE_BATCH_*_CONCURRENCY` (threads per pod, per pool); the FineEdge call budget is **cluster-wide** (`FINEDGE_API_RATE_LIMIT_PER_MINUTE` × headroom) and does not need dividing by replica count – adding pods adds scheduling capacity, not API calls. Size `FINEDGE_DB_POOL_SIZE` ≥ 2 × concurrent jobs. Graceful shutdown: `terminationGracePeriodSeconds: 90` > Spring's 45 s phase timeout + 30 s run-stop wait. Probes: `/actuator/health/liveness|readiness` (public).

## Monitoring

* Metrics (`/actuator/prometheus`, role `MONITOR`; configure your scraper with basic auth): `finedge.job.executions{job,status}`, `finedge.job.duration`, `finedge.records{dataset,type=fetched|changed|rejected}`, `finedge.api.request{outcome,status}`, `finedge.retry.attempts`, `finedge.retry.queue.depth{status}`, `finedge.job.permanent_failures`, `finedge.dataset.freshness.lag.seconds{dataset}`, `finedge.reconciliation.discrepancies`, `finedge.reconciliation.repairs{outcome}`, `finedge.reconciliation.unresolved{dataset}`, `finedge.schedule.skipped`.
* Logs: JSON on stdout with `correlationId`, `runId`, `jobId`, `batchExecutionId`. Secrets are never logged; the API token is never written to `finedge_api_request_log`.
* Alerts (`finedge.alert` logger + optional https webhook `FINEDGE_ALERT_WEBHOOK_URL`, deduplicated per key with a cooldown): permanent failure, retry limit exceeded, authentication failure, invalid source schema, reconciliation failure, high discrepancy count, auto-repair failure, pod-loss recovery, dependency unmet.
* `GET /monitoring/summary` answers: what is running, what failed, what runs next, pending/exhausted retries, stale datasets, last reconciliation, unresolved discrepancies, open alerts. SQL equivalents: [docs/operational-queries.sql](docs/operational-queries.sql).

## Troubleshooting

See the [runbook](docs/RUNBOOK.md). Quick map: `409 already has a RUNNING execution` → a run is live (or a dead one is awaiting lease expiry ≤ 90 s) · `503 NOT_CONFIGURED` → `FINEDGE_API_KEY` missing · `409 DEPENDENCY_UNMET` → run the prerequisite dataset first · run `FAILED` with category `AUTHENTICATION` → key invalid/expired (not retried) · reconciliation `PARTIAL` → look at `unverifiable_partitions` in the run report.

## Status & limitations

**Implemented and tested** (143 automated tests: 49 unit, 94 integration on PostgreSQL 17.5 with a mock FineEdge): migrations & `finedge_` naming; HTTP retry/backoff/Retry-After/rate limit; normalisation & hashing; all 8 dataset pipelines (full, incremental, backfill, idempotency, precision, quarantine/fail policy, dependencies, single-run lock); step-level retry with chunk rollback; checkpoint safety and same-instance restart without re-fetching committed partitions; durable retry queue, exhaustion, manual retry, claim exclusivity, lease reclaim; pod-loss recovery by lease expiry; Quartz dynamic schedules, pause/resume, persistence, validation, default Sunday 02:00 IST, and two clustered nodes never double-firing; reconciliation (match, missing, mismatch incl. tampered hash, extras, unverifiable, invalid source, safety brake, three repair modes, failure → resume, exhaustion, concurrent with ingestion); REST security/validation/pagination/error shape/audit.

**Verified live** (real key, real API, throwaway local PostgreSQL, ITC / RELIANCE / HDFCBANK): **39 datasets** (the 8 original + 31 of the new 37) ingested through the real pipeline and then reconciled against the live source – every reconcilable one ended `COMPLETED` with every partition verified and zero missing/changed/extra records (e.g. 12,892 daily price ratios, 18,390 corporate actions, 6,565 quotes, 721 financial statements, 5,637 index valuation rows, all JSONB documents). Re-ingestion changes 0 rows; a deliberately deleted/altered row was detected and auto-repaired against the live source. Live testing found and fixed four API quirks that mocks could not (`rows:null`, `dates:null`, the unstable `quarter` field, entitlement codes) – see *Scope & entitlement*. The 6 licence-blocked endpoints (`IPO_CALENDAR`, `RESULTS_CALENDAR`, `DATA_REFRESH`, `COMMODITY_*`) were run live and fail cleanly as `NOT_ENTITLED`; their pipelines are exercised by the mock test only. `LIVE_QUOTE_V1/V2` (point-in-time) and `DATA_REFRESH` are not reconcilable by design.

**Not exercised**
* **No data has been ingested into the production database** – only the `finedge_` tables (migrations V1–V9: 68 tables, config seeds for 45 datasets / 90 jobs / 90 schedules) exist there; running ingestion there is a separate decision. Scheduling only starts once the service is deployed.
* The Docker image was **not built** (Docker daemon not running) and manifests were only client-side dry-run validated; the Testcontainers path is untested for the same reason.
* Graceful-shutdown coordinator and `max_duration_seconds` enforcement have no automated tests. `DUPLICATE_IN_DB`/`INVALID_TARGET` classification is unreachable in tests (primary keys prevent duplicates).
* Unknown-symbol behaviour is odd (one probe returned HTTP 429 with body `null` then `{"error":"InternalServerError"}`); the client retries 429 up to the attempt limit.
* Built with `--release 17`; the dev machine has no JDK 21 (Docker image runs JRE 21).

**Designed but not implemented**: per-dataset parallel workers inside one job (jobs are sequential per dataset; parallelism is across jobs); "missed scheduled execution" alert (Quartz misfire policy applies, no separate detector); rotating full-history reconciliation schedule (use `fullHistory`/`windowDays` manually); email/chat alert channels (webhook only); tombstone-based deletion (deletions are never automatic).

**Blocked**: the 22 `/enterprise/*` operations (enterprise plan); every symbol other than the entitled sample companies (`ER0012`).

The DB credential in `.env` is an admin account on what appears to be the production database; create a dedicated least-privilege role before running the service.
