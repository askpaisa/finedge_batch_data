-- FineEdge operational tables. Every object (table, index, constraint) is prefixed finedge_.

CREATE TABLE finedge_api_catalog (
    api_id               BIGSERIAL PRIMARY KEY,
    api_name             TEXT NOT NULL,
    http_method          TEXT NOT NULL,
    endpoint_path        TEXT NOT NULL,
    tag                  TEXT,
    tier                 TEXT NOT NULL DEFAULT 'STANDARD',      -- STANDARD | ENTERPRISE
    summary              TEXT,
    description          TEXT,
    auth_type            TEXT NOT NULL DEFAULT 'API_KEY_QUERY_TOKEN',
    parameters           JSONB NOT NULL DEFAULT '[]',
    response_types       TEXT,
    pagination           TEXT NOT NULL DEFAULT 'NONE',
    supports_date_filter BOOLEAN NOT NULL DEFAULT FALSE,
    dataset_id           TEXT,
    integration_status   TEXT NOT NULL DEFAULT 'AVAILABLE_NOT_INTEGRATED',
    target_table         TEXT,
    business_key         TEXT,
    suggested_frequency  TEXT,
    reconciliation_method TEXT,
    dependencies         TEXT,
    notes                TEXT,
    spec_source          TEXT NOT NULL DEFAULT 'https://data.finedgeapi.com/swagger/doc.json',
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT finedge_api_catalog_uq UNIQUE (http_method, endpoint_path)
);

CREATE TABLE finedge_retry_policy (
    policy_id                 TEXT PRIMARY KEY,
    api_max_attempts          INT NOT NULL DEFAULT 5,
    api_initial_delay_seconds INT NOT NULL DEFAULT 10,
    api_backoff_multiplier    NUMERIC(4,2) NOT NULL DEFAULT 2,
    api_max_delay_seconds     INT NOT NULL DEFAULT 120,
    step_retry_limit          INT NOT NULL DEFAULT 3,
    recovery_max_attempts     INT NOT NULL DEFAULT 3,
    recovery_delays_minutes   TEXT NOT NULL DEFAULT '5,15,45',
    customized                BOOLEAN NOT NULL DEFAULT FALSE,   -- TRUE once edited via API: environment defaults then no longer apply
    updated_at                TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE finedge_dataset_config (
    dataset_id          TEXT PRIMARY KEY,
    description         TEXT,
    target_table        TEXT NOT NULL,
    endpoint_path       TEXT NOT NULL,
    enabled             BOOLEAN NOT NULL DEFAULT TRUE,
    history_start_date  DATE,
    watermark_date      DATE,                     -- incremental checkpoint (only moved by FULL/INCREMENTAL runs)
    last_success_at     TIMESTAMPTZ,
    last_success_run_id BIGINT,
    lookback_days       INT NOT NULL DEFAULT 7,
    window_days         INT NOT NULL DEFAULT 30,  -- partition width for date-range APIs
    chunk_size          INT NOT NULL DEFAULT 500,
    api_timeout_seconds INT NOT NULL DEFAULT 30,
    db_timeout_seconds  INT NOT NULL DEFAULT 60,
    stale_after_hours   INT NOT NULL DEFAULT 48,
    dq_policy           TEXT NOT NULL DEFAULT 'QUARANTINE',   -- QUARANTINE | FAIL
    retry_policy_id     TEXT NOT NULL DEFAULT 'DEFAULT' REFERENCES finedge_retry_policy(policy_id),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE finedge_job_config (
    job_id               TEXT PRIMARY KEY,
    dataset_id           TEXT NOT NULL REFERENCES finedge_dataset_config(dataset_id),
    job_type             TEXT NOT NULL,                 -- INGESTION | RECONCILIATION
    default_mode         TEXT NOT NULL,                 -- FULL | INCREMENTAL | RECONCILE
    enabled              BOOLEAN NOT NULL DEFAULT TRUE,
    priority             INT NOT NULL DEFAULT 5,
    max_duration_seconds INT NOT NULL DEFAULT 14400,
    concurrency_policy   TEXT NOT NULL DEFAULT 'SKIP_IF_RUNNING',
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE finedge_job_schedule (
    job_id          TEXT PRIMARY KEY REFERENCES finedge_job_config(job_id),
    cron_expression TEXT NOT NULL,                      -- Quartz cron
    time_zone       TEXT NOT NULL DEFAULT 'Asia/Kolkata',
    enabled         BOOLEAN NOT NULL DEFAULT TRUE,      -- FALSE == paused
    start_at        TIMESTAMPTZ,
    end_at          TIMESTAMPTZ,
    mode            TEXT NOT NULL,
    misfire_policy  TEXT NOT NULL DEFAULT 'FIRE_ONCE_NOW',  -- FIRE_ONCE_NOW | DO_NOTHING | IGNORE
    updated_by      TEXT,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE finedge_job_dependency (
    dataset_id            TEXT NOT NULL REFERENCES finedge_dataset_config(dataset_id),
    depends_on_dataset_id TEXT NOT NULL REFERENCES finedge_dataset_config(dataset_id),
    reason                TEXT,
    PRIMARY KEY (dataset_id, depends_on_dataset_id),
    CONSTRAINT finedge_job_dependency_no_self CHECK (dataset_id <> depends_on_dataset_id)
);

CREATE TABLE finedge_ingestion_run (
    run_id                  BIGSERIAL PRIMARY KEY,
    job_id                  TEXT NOT NULL REFERENCES finedge_job_config(job_id),
    dataset_id              TEXT NOT NULL,
    job_type                TEXT NOT NULL,
    mode                    TEXT NOT NULL,
    run_key                 TEXT NOT NULL,                -- identifying param; identical across restarts
    parent_run_id           BIGINT,
    attempt                 INT NOT NULL DEFAULT 1,
    trigger_source          TEXT NOT NULL,                -- SCHEDULE | MANUAL | RECOVERY | RECONCILIATION
    params                  JSONB NOT NULL DEFAULT '{}',
    status                  TEXT NOT NULL,                -- RUNNING | COMPLETED | FAILED | STOPPED | ABANDONED | CANCELLED | REJECTED
    owner_id                TEXT,
    heartbeat_at            TIMESTAMPTZ,
    lease_expires_at        TIMESTAMPTZ,
    batch_job_instance_id   BIGINT,
    batch_job_execution_id  BIGINT,
    started_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at                TIMESTAMPTZ,
    records_read            BIGINT NOT NULL DEFAULT 0,
    records_written         BIGINT NOT NULL DEFAULT 0,
    records_changed         BIGINT NOT NULL DEFAULT 0,
    records_rejected        BIGINT NOT NULL DEFAULT 0,
    error_summary           TEXT,
    stop_requested          BOOLEAN NOT NULL DEFAULT FALSE,
    stop_reason             TEXT
);
-- Database-level guarantee: one active run per job.
CREATE UNIQUE INDEX finedge_ingestion_run_one_running ON finedge_ingestion_run (job_id) WHERE status = 'RUNNING';
CREATE INDEX finedge_ingestion_run_job_idx ON finedge_ingestion_run (job_id, run_id DESC);
CREATE INDEX finedge_ingestion_run_lease_idx ON finedge_ingestion_run (lease_expires_at) WHERE status = 'RUNNING';
CREATE INDEX finedge_ingestion_run_key_idx ON finedge_ingestion_run (job_id, run_key);

CREATE TABLE finedge_ingestion_checkpoint (
    dataset_id    TEXT NOT NULL,
    run_key       TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    status        TEXT NOT NULL,                          -- IN_PROGRESS | DONE
    records       BIGINT NOT NULL DEFAULT 0,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset_id, run_key, partition_key)
);

CREATE TABLE finedge_checkpoint_history (
    history_id         BIGSERIAL PRIMARY KEY,
    dataset_id         TEXT NOT NULL,
    previous_watermark DATE,
    new_watermark      DATE,
    run_id             BIGINT,
    changed_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE finedge_api_request_log (
    id             BIGSERIAL PRIMARY KEY,
    run_id         BIGINT,
    dataset_id     TEXT,
    endpoint       TEXT NOT NULL,
    params_redacted TEXT,
    attempt        INT NOT NULL,
    http_status    INT,
    duration_ms    BIGINT,
    outcome        TEXT NOT NULL,
    error_class    TEXT,
    error_message  TEXT,
    requested_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX finedge_api_request_log_time_idx ON finedge_api_request_log (requested_at);
CREATE INDEX finedge_api_request_log_run_idx ON finedge_api_request_log (run_id);

CREATE TABLE finedge_ingestion_error (
    error_id      BIGSERIAL PRIMARY KEY,
    run_id        BIGINT,
    dataset_id    TEXT,
    partition_key TEXT,
    phase         TEXT NOT NULL,
    error_class   TEXT,
    message       TEXT,
    occurred_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX finedge_ingestion_error_run_idx ON finedge_ingestion_error (run_id);

CREATE TABLE finedge_retry_queue (
    retry_id               BIGSERIAL PRIMARY KEY,
    job_id                 TEXT NOT NULL,
    dataset_id             TEXT NOT NULL,
    original_run_id        BIGINT,
    batch_job_instance_id  BIGINT,
    batch_job_execution_id BIGINT,
    run_key                TEXT NOT NULL,
    job_parameters         JSONB NOT NULL,
    failure_category       TEXT NOT NULL,
    attempt_count          INT NOT NULL DEFAULT 0,
    max_attempts           INT NOT NULL,
    delays_minutes         TEXT NOT NULL,
    next_retry_at          TIMESTAMPTZ NOT NULL,
    last_error             TEXT,
    error_history          JSONB NOT NULL DEFAULT '[]',
    status                 TEXT NOT NULL DEFAULT 'PENDING',  -- PENDING | CLAIMED | SUCCEEDED | EXHAUSTED | CANCELLED
    lock_owner             TEXT,
    lease_expires_at       TIMESTAMPTZ,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at           TIMESTAMPTZ
);
CREATE UNIQUE INDEX finedge_retry_queue_active_uq ON finedge_retry_queue (job_id, run_key) WHERE status IN ('PENDING','CLAIMED');
CREATE INDEX finedge_retry_queue_due_idx ON finedge_retry_queue (next_retry_at) WHERE status = 'PENDING';
CREATE INDEX finedge_retry_queue_status_idx ON finedge_retry_queue (status, created_at DESC);

CREATE TABLE finedge_job_recovery_log (
    id         BIGSERIAL PRIMARY KEY,
    run_id     BIGINT,
    retry_id   BIGINT,
    job_id     TEXT,
    action     TEXT NOT NULL,
    detail     TEXT,
    actor      TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE finedge_reconciliation_config (
    dataset_id               TEXT PRIMARY KEY REFERENCES finedge_dataset_config(dataset_id),
    enabled                  BOOLEAN NOT NULL DEFAULT TRUE,
    window_days              INT NOT NULL DEFAULT 30,
    full_history             BOOLEAN NOT NULL DEFAULT FALSE,
    repair_mode              TEXT NOT NULL DEFAULT 'REPORT_ONLY',   -- REPORT_ONLY | AUTO_REPAIR_SAFE | MANUAL_APPROVAL
    auto_repair_max_ratio    NUMERIC(5,4) NOT NULL DEFAULT 0.2000,  -- safety brake
    high_discrepancy_threshold INT NOT NULL DEFAULT 100,
    detect_extra_records     BOOLEAN NOT NULL DEFAULT FALSE,        -- only enable once the source is proven to return a COMPLETE set for the compared scope
    updated_by               TEXT,
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE finedge_reconciliation_run (
    recon_run_id          BIGSERIAL PRIMARY KEY,
    dataset_id            TEXT NOT NULL,
    run_key               TEXT NOT NULL,
    status                TEXT NOT NULL,        -- RUNNING | COMPLETED | PARTIAL | FAILED
    repair_mode           TEXT NOT NULL,
    trigger_source        TEXT NOT NULL,
    window_from           DATE,
    window_to             DATE,
    last_run_id           BIGINT,                -- latest ingestion_run (execution attempt) that worked on this reconciliation
    started_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at              TIMESTAMPTZ,
    partitions_total      INT NOT NULL DEFAULT 0,
    partitions_verified   INT NOT NULL DEFAULT 0,
    partitions_unverifiable INT NOT NULL DEFAULT 0,
    source_records        BIGINT NOT NULL DEFAULT 0,
    db_records            BIGINT NOT NULL DEFAULT 0,
    matched               BIGINT NOT NULL DEFAULT 0,
    missing               BIGINT NOT NULL DEFAULT 0,
    changed               BIGINT NOT NULL DEFAULT 0,
    duplicates            BIGINT NOT NULL DEFAULT 0,
    extra                 BIGINT NOT NULL DEFAULT 0,
    invalid_source        BIGINT NOT NULL DEFAULT 0,
    repaired              BIGINT NOT NULL DEFAULT 0,
    repair_failed         BIGINT NOT NULL DEFAULT 0,
    unresolved            BIGINT NOT NULL DEFAULT 0,
    error_summary         TEXT,
    CONSTRAINT finedge_reconciliation_run_uq UNIQUE (dataset_id, run_key)
);
CREATE INDEX finedge_reconciliation_run_ds_idx ON finedge_reconciliation_run (dataset_id, recon_run_id DESC);

CREATE TABLE finedge_reconciliation_result (
    result_id      BIGSERIAL PRIMARY KEY,
    recon_run_id   BIGINT NOT NULL REFERENCES finedge_reconciliation_run(recon_run_id),
    partition_key  TEXT NOT NULL,
    status         TEXT NOT NULL,                 -- VERIFIED | UNVERIFIABLE
    reason         TEXT,
    source_records BIGINT NOT NULL DEFAULT 0,
    db_records     BIGINT NOT NULL DEFAULT 0,
    matched        BIGINT NOT NULL DEFAULT 0,
    discrepancies  BIGINT NOT NULL DEFAULT 0,
    completed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT finedge_reconciliation_result_uq UNIQUE (recon_run_id, partition_key)
);

CREATE TABLE finedge_reconciliation_discrepancy (
    discrepancy_id BIGSERIAL PRIMARY KEY,
    recon_run_id   BIGINT NOT NULL REFERENCES finedge_reconciliation_run(recon_run_id),
    dataset_id     TEXT NOT NULL,
    partition_key  TEXT NOT NULL,
    business_key   TEXT NOT NULL,
    affected_date  DATE,
    source_hash    TEXT,
    db_hash        TEXT,
    difference_type TEXT NOT NULL,   -- MISSING_IN_DB | VALUE_MISMATCH | STALE_RECORD | DUPLICATE_IN_DB | EXTRA_IN_DB | INVALID_SOURCE | INVALID_TARGET
    changed_fields TEXT[],
    severity       TEXT NOT NULL,
    repair_eligible BOOLEAN NOT NULL DEFAULT FALSE,
    repair_status  TEXT NOT NULL DEFAULT 'NONE',  -- NONE | PENDING_APPROVAL | REPAIRED | FAILED | SKIPPED
    source_record  JSONB,
    detected_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at    TIMESTAMPTZ
);
CREATE INDEX finedge_reconciliation_discrepancy_run_idx ON finedge_reconciliation_discrepancy (recon_run_id, difference_type);
CREATE INDEX finedge_reconciliation_discrepancy_open_idx ON finedge_reconciliation_discrepancy (dataset_id) WHERE resolved_at IS NULL;

CREATE TABLE finedge_reconciliation_repair (
    repair_id      BIGSERIAL PRIMARY KEY,
    discrepancy_id BIGINT NOT NULL REFERENCES finedge_reconciliation_discrepancy(discrepancy_id),
    recon_run_id   BIGINT NOT NULL,
    action         TEXT NOT NULL,
    outcome        TEXT NOT NULL,          -- SUCCESS | FAILED | VERIFICATION_FAILED
    verified       BOOLEAN NOT NULL DEFAULT FALSE,
    detail         TEXT,
    actor          TEXT,
    attempted_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE finedge_data_quality_issue (
    issue_id      BIGSERIAL PRIMARY KEY,
    run_id        BIGINT,
    dataset_id    TEXT NOT NULL,
    partition_key TEXT,
    business_key  TEXT,
    rule          TEXT NOT NULL,
    severity      TEXT NOT NULL,
    message       TEXT,
    detected_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX finedge_data_quality_issue_ds_idx ON finedge_data_quality_issue (dataset_id, detected_at DESC);

CREATE TABLE finedge_raw_payload (
    payload_id   BIGSERIAL PRIMARY KEY,
    run_id       BIGINT,
    dataset_id   TEXT NOT NULL,
    business_key TEXT,
    reason       TEXT NOT NULL,
    payload      JSONB NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE finedge_audit_log (
    audit_id       BIGSERIAL PRIMARY KEY,
    actor          TEXT NOT NULL,
    action         TEXT NOT NULL,
    entity_type    TEXT NOT NULL,
    entity_id      TEXT,
    old_value      JSONB,
    new_value      JSONB,
    correlation_id TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX finedge_audit_log_time_idx ON finedge_audit_log (created_at DESC);

CREATE TABLE finedge_alert_event (
    alert_key    TEXT PRIMARY KEY,
    alert_type   TEXT NOT NULL,
    severity     TEXT NOT NULL,
    last_message TEXT,
    first_seen   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_sent_at TIMESTAMPTZ,
    occurrences  BIGINT NOT NULL DEFAULT 1,
    resolved_at  TIMESTAMPTZ
);
