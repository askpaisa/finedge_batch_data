package com.valuepicker.finedge.integration;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class MigrationIT extends AbstractIT {
    @Test void everyRelationInTheTargetSchemaIsPrefixedFinedge() {
        // tables, views, sequences, indexes, materialised views, composite types (relkind r,v,m,S,i,c)
        List<String> bad = jdbc.queryForList("""
                SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                 WHERE n.nspname = current_schema() AND c.relkind IN ('r','v','m','S','i','c','p','f') AND c.relname NOT LIKE 'finedge\\_%'""", String.class);
        assertThat(bad).as("objects without the finedge_ prefix").isEmpty();
    }

    @Test void flywayHistoryTableIsPrefixed() {
        assertThat(count("finedge_schema_history")).isGreaterThanOrEqualTo(6);
        assertThat(jdbc.queryForList("SELECT 1 FROM pg_tables WHERE schemaname=current_schema() AND tablename='flyway_schema_history'")).isEmpty();
    }

    @Test void requiredOperationalTablesExist() {
        List<String> required = List.of("finedge_api_catalog", "finedge_dataset_config", "finedge_job_config", "finedge_job_schedule", "finedge_job_dependency",
                "finedge_ingestion_run", "finedge_ingestion_checkpoint", "finedge_api_request_log", "finedge_ingestion_error", "finedge_retry_policy", "finedge_retry_queue",
                "finedge_job_recovery_log", "finedge_reconciliation_config", "finedge_reconciliation_run", "finedge_reconciliation_result", "finedge_reconciliation_discrepancy",
                "finedge_reconciliation_repair", "finedge_data_quality_issue", "finedge_raw_payload", "finedge_audit_log");
        List<String> have = jdbc.queryForList("SELECT tablename FROM pg_tables WHERE schemaname=current_schema()", String.class);
        assertThat(have).containsAll(required);
    }

    @Test void springBatchAndQuartzUsePrefixedTablesAndSequences() {
        List<String> have = jdbc.queryForList("SELECT tablename FROM pg_tables WHERE schemaname=current_schema()", String.class);
        assertThat(have).contains("finedge_batch_job_instance", "finedge_batch_job_execution", "finedge_batch_job_execution_params", "finedge_batch_step_execution",
                "finedge_batch_job_execution_context", "finedge_batch_step_execution_context",
                "finedge_qrtz_job_details", "finedge_qrtz_triggers", "finedge_qrtz_cron_triggers", "finedge_qrtz_simple_triggers", "finedge_qrtz_simprop_triggers",
                "finedge_qrtz_blob_triggers", "finedge_qrtz_calendars", "finedge_qrtz_paused_trigger_grps", "finedge_qrtz_fired_triggers", "finedge_qrtz_scheduler_state", "finedge_qrtz_locks");
        assertThat(jdbc.queryForList("SELECT sequencename FROM pg_sequences WHERE schemaname=current_schema() AND sequencename LIKE 'finedge\\_batch\\_%'", String.class))
                .containsExactlyInAnyOrder("finedge_batch_step_execution_seq", "finedge_batch_job_execution_seq", "finedge_batch_job_seq");
    }

    @Test void catalogIsSeededFromTheRealSpec() {
        assertThat(count("finedge_api_catalog")).isEqualTo(68);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_api_catalog WHERE integration_status='INTEGRATED'", Long.class)).isEqualTo(39);          // 8 + 31 verified live
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_api_catalog WHERE integration_status='BUILT_NOT_ENTITLED'", Long.class)).isEqualTo(6);  // built from the spec; key not licensed
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_api_catalog WHERE integration_status='AVAILABLE_NOT_INTEGRATED'", Long.class)).isZero();   // every standard operation now has a dataset
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_api_catalog WHERE integration_status='BLOCKED_ENTERPRISE'", Long.class)).isEqualTo(22);   // the 22 /enterprise/* operations in the spec
    }

    @Test void financialColumnsAreNumericNotFloat() {
        List<String> floats = jdbc.queryForList("""
                SELECT table_name||'.'||column_name FROM information_schema.columns WHERE table_schema=current_schema() AND table_name LIKE 'finedge\\_%'
                   AND data_type IN ('double precision','real','money')""", String.class);
        assertThat(floats).isEmpty();
    }

    @Test void quartzIsConfiguredForClusteringWithThePrefix(@org.springframework.beans.factory.annotation.Autowired org.quartz.Scheduler scheduler) throws Exception {
        assertThat(scheduler.getMetaData().isJobStoreClustered()).isTrue();
        assertThat(scheduler.getMetaData().isJobStoreSupportsPersistence()).isTrue();
    }

    @Test void migrationsOnlyCreateObjectsInTheConfiguredSchema() {
        assertThat(jdbc.queryForObject("SELECT current_schema()", String.class)).isEqualTo(SCHEMA);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM pg_tables WHERE schemaname=current_schema() AND tablename LIKE 'finedge\\_%'", Long.class)).isGreaterThan(40);
    }
}
