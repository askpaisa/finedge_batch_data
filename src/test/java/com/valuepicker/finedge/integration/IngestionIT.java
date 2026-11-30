package com.valuepicker.finedge.integration;

import com.valuepicker.finedge.exception.FinedgeExceptions.ConflictException;
import com.valuepicker.finedge.exception.FinedgeExceptions.DependencyUnmetException;
import okhttp3.mockwebserver.MockResponse;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.*;

class IngestionIT extends AbstractIT {
    static final Map<String, String> Y2025 = Map.of("from", "2025-01-01", "to", "2025-12-31");

    @Test void fullIngestionLoadsEveryDataset() {
        loadReferenceData();
        assertThat(run("ingest-holidays", "FULL")).isEqualTo("COMPLETED");
        assertThat(run("ingest-corporate_actions", "INCREMENTAL")).isEqualTo("COMPLETED");
        assertThat(awaitRun(launch("ingest-daily_quotes", "BACKFILL", Y2025))).isEqualTo("COMPLETED");
        assertThat(awaitRun(launch("ingest-index_prices", "BACKFILL", Map.of("from", "2025-03-01", "to", "2025-03-31")))).isEqualTo("COMPLETED");
        assertThat(count("finedge_stock_symbol")).isEqualTo(2);
        assertThat(count("finedge_market_holiday")).isEqualTo(1);
        assertThat(count("finedge_index_master")).isEqualTo(1);
        assertThat(count("finedge_daily_quote")).isEqualTo(8);          // 2 symbols x 4 days
        assertThat(count("finedge_index_price_daily")).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT constituents::text FROM finedge_index_master", String.class)).contains("ITC");
    }

    @Test void financialPrecisionIsPreservedExactly() {
        loadReferenceData();
        ROUTES.put("/api/v2/daily-quotes/", r -> json(quotesJson(r.getRequestUrl().pathSegments().get(3), "2025", "1234567.123456")));
        assertThat(awaitRun(launch("ingest-daily_quotes", "BACKFILL", Y2025))).isEqualTo("COMPLETED");
        assertThat(jdbc.queryForObject("SELECT close FROM finedge_daily_quote LIMIT 1", BigDecimal.class)).isEqualByComparingTo("1234567.123456");
    }

    @Test void reloadingIsIdempotent_andUnchangedRowsAreNotRewritten() {
        assertThat(run("ingest-stock_symbols", "FULL")).isEqualTo("COMPLETED");
        var before = jdbc.queryForList("SELECT symbol, updated_at, ingested_at FROM finedge_stock_symbol ORDER BY symbol");
        assertThat(run("ingest-stock_symbols", "FULL")).isEqualTo("COMPLETED");
        assertThat(count("finedge_stock_symbol")).isEqualTo(2);
        assertThat(jdbc.queryForList("SELECT symbol, updated_at, ingested_at FROM finedge_stock_symbol ORDER BY symbol")).isEqualTo(before);
        assertThat(jdbc.queryForObject("SELECT records_changed FROM finedge_ingestion_run ORDER BY run_id DESC LIMIT 1", Long.class)).isZero();
    }

    @Test void sourceCorrectionsAreAppliedByUpsert() {
        assertThat(run("ingest-stock_symbols", "FULL")).isEqualTo("COMPLETED");
        ROUTES.put("/api/v1/stock-symbols", r -> json("[{\"symbol\":\"ITC\",\"nse_code\":\"ITC\",\"bse_code\":\"500875\",\"name\":\"ITC Limited\",\"consolidated_ind\":true},{\"symbol\":\"RELIANCE\",\"nse_code\":\"RELIANCE\",\"bse_code\":\"500325\",\"name\":\"Reliance Industries\",\"consolidated_ind\":true}]"));
        assertThat(run("ingest-stock_symbols", "FULL")).isEqualTo("COMPLETED");
        assertThat(jdbc.queryForObject("SELECT name FROM finedge_stock_symbol WHERE symbol='ITC'", String.class)).isEqualTo("ITC Limited");
        assertThat(jdbc.queryForObject("SELECT records_changed FROM finedge_ingestion_run ORDER BY run_id DESC LIMIT 1", Long.class)).isEqualTo(1);
    }

    @Test void incrementalWindowIsWatermarkMinusLookback_andWatermarkAdvancesOnlyOnSuccess() {
        jdbc.update("UPDATE finedge_dataset_config SET watermark_date='2026-05-20', lookback_days=7 WHERE dataset_id='CORPORATE_ACTIONS'");
        assertThat(run("ingest-corporate_actions", "INCREMENTAL")).isEqualTo("COMPLETED");
        var req = REQUESTS.stream().filter(r -> r.getPath().startsWith("/api/v1/corporate-actions/all")).findFirst().orElseThrow();
        assertThat(req.getRequestUrl().queryParameter("from_date")).isEqualTo("2026-05-13");
        assertThat(jdbc.queryForObject("SELECT watermark_date FROM finedge_dataset_config WHERE dataset_id='CORPORATE_ACTIONS'", LocalDate.class)).isEqualTo(runService.today());
        assertThat(count("finedge_corporate_action")).isEqualTo(1);
        assertThat(count("finedge_checkpoint_history")).isEqualTo(1);
    }

    @Test void firstIncrementalRunWithoutWatermarkOnlyLooksBackByLookback_notFullHistory() {
        assertThat(run("ingest-symbol_changes", "INCREMENTAL")).isEqualTo("COMPLETED");
        var req = REQUESTS.stream().filter(r -> r.getPath().startsWith("/api/v1/symbol-changes")).findFirst().orElseThrow();
        assertThat(LocalDate.parse(req.getRequestUrl().queryParameter("from_date"))).isEqualTo(runService.today().minusDays(7));
    }

    @Test void backfillIsPartitionedAndNeverMovesTheIncrementalWatermark() {
        jdbc.update("UPDATE finedge_dataset_config SET watermark_date='2026-05-20' WHERE dataset_id='CORPORATE_ACTIONS'");
        assertThat(awaitRun(launch("ingest-corporate_actions", "BACKFILL", Map.of("from", "2026-01-01", "to", "2026-03-31")))).isEqualTo("COMPLETED");   // 90 days / 30-day windows
        assertThat(hits("/api/v1/corporate-actions/all")).isEqualTo(3);
        assertThat(jdbc.queryForObject("SELECT watermark_date FROM finedge_dataset_config WHERE dataset_id='CORPORATE_ACTIONS'", LocalDate.class)).isEqualTo(LocalDate.of(2026, 5, 20));
        assertThat(jdbc.queryForObject("SELECT last_success_at FROM finedge_dataset_config WHERE dataset_id='CORPORATE_ACTIONS'", Object.class)).isNull();
    }

    @Test void dependentDatasetCannotRunBeforeItsReferenceData() {
        assertThatThrownBy(() -> launch("ingest-daily_quotes", "BACKFILL", Y2025)).isInstanceOf(DependencyUnmetException.class);
        assertThat(count("finedge_ingestion_run")).isZero();   // refused before any lock/run row
    }

    @Test void onlyOneExecutionPerJobAtATime() {
        ROUTES.put("/api/v1/stock-symbols", r -> json("[{\"symbol\":\"ITC\"}]").setBodyDelay(1500, java.util.concurrent.TimeUnit.MILLISECONDS));
        long first = launch("ingest-stock_symbols", "FULL");
        assertThatThrownBy(() -> launch("ingest-stock_symbols", "FULL")).isInstanceOf(ConflictException.class).hasMessageContaining("already has a RUNNING");
        assertThat(awaitRun(first)).isEqualTo("COMPLETED");
        assertThat(run("ingest-stock_symbols", "FULL")).isEqualTo("COMPLETED");   // lock released
    }

    @Test void invalidRecordsAreQuarantined_notSilentlyDropped_andOthersStillLoad() {
        loadReferenceData();
        ROUTES.put("/api/v2/daily-quotes/", r -> json("{\"symbol\":\"X\",\"price\":[{\"quotes_date\":\"2025-11-02\",\"close\":1.5},{\"quotes_date\":\"not-a-date\",\"close\":2},{\"quotes_date\":\"2025-11-04\",\"close\":3}]}"));
        assertThat(awaitRun(launch("ingest-daily_quotes", "BACKFILL", Y2025))).isEqualTo("COMPLETED");
        assertThat(count("finedge_daily_quote")).isEqualTo(4);   // 2 valid x 2 symbols
        assertThat(jdbc.queryForObject("SELECT records_rejected FROM finedge_ingestion_run ORDER BY run_id DESC LIMIT 1", Long.class)).isEqualTo(2);
        assertThat(count("finedge_data_quality_issue")).isEqualTo(2);
        assertThat(count("finedge_raw_payload")).isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT payload->>'quotes_date' FROM finedge_raw_payload LIMIT 1", String.class)).isEqualTo("not-a-date");
    }

    @Test void failPolicyStopsTheRun_withoutRetryingAPermanentDataProblem() {
        loadReferenceData();
        jdbc.update("UPDATE finedge_dataset_config SET dq_policy='FAIL' WHERE dataset_id='DAILY_QUOTES'");
        ROUTES.put("/api/v2/daily-quotes/", r -> json("{\"symbol\":\"X\",\"price\":[{\"quotes_date\":\"bad\",\"close\":2}]}"));
        assertThat(awaitRun(launch("ingest-daily_quotes", "BACKFILL", Y2025))).isEqualTo("FAILED");
        assertThat(count("finedge_retry_queue")).isZero();        // DATA_QUALITY is not retryable
        assertThat(count("finedge_daily_quote")).isZero();
    }

    @Test void transientDatabaseErrorIsRetriedByTheStep_withChunkRollbackAndNoDuplicates() {
        loadReferenceData();
        jdbc.execute("CREATE SEQUENCE finedge_it_once");
        jdbc.execute("""
                CREATE FUNCTION finedge_it_fail_once() RETURNS trigger AS $$ BEGIN
                  IF nextval('finedge_it_once') = 1 THEN RAISE EXCEPTION 'simulated serialization failure' USING ERRCODE = '40001'; END IF; RETURN NEW; END $$ LANGUAGE plpgsql""");
        jdbc.execute("CREATE TRIGGER finedge_it_trg BEFORE INSERT ON finedge_daily_quote FOR EACH ROW EXECUTE FUNCTION finedge_it_fail_once()");
        try {
            assertThat(awaitRun(launch("ingest-daily_quotes", "BACKFILL", Y2025))).isEqualTo("COMPLETED");
            assertThat(count("finedge_daily_quote")).isEqualTo(8);
            assertThat(jdbc.queryForObject("SELECT sum(rollback_count) FROM finedge_batch_step_execution WHERE step_name='ingest' AND job_execution_id=(SELECT max(job_execution_id) FROM finedge_batch_step_execution)", Long.class)).isGreaterThanOrEqualTo(1);
            assertThat(count("finedge_retry_queue")).isZero();     // handled inside the step; no job-level recovery needed
        } finally {
            jdbc.execute("DROP TRIGGER finedge_it_trg ON finedge_daily_quote"); jdbc.execute("DROP FUNCTION finedge_it_fail_once()"); jdbc.execute("DROP SEQUENCE finedge_it_once");
        }
    }

    @Test void failedRunKeepsCommittedPartitions_doesNotAdvanceWatermark_andRecoveryResumesTheSameInstance() {
        loadReferenceData();
        AtomicBoolean relianceDown = new AtomicBoolean(true);
        ROUTES.put("/api/v2/daily-quotes/", r -> {
            String sym = r.getRequestUrl().pathSegments().get(3);
            if (sym.equals("RELIANCE") && relianceDown.get()) return new MockResponse().setResponseCode(503);
            return json(quotesJson(sym, r.getRequestUrl().queryParameter("from"), "100.125"));
        });
        long run1 = launch("ingest-daily_quotes", "BACKFILL", Y2025);
        assertThat(awaitRun(run1)).isEqualTo("FAILED");
        String runKey = jdbc.queryForObject("SELECT run_key FROM finedge_ingestion_run WHERE run_id=?", String.class, run1);

        // committed work survives; nothing past the failure is checkpointed
        assertThat(jdbc.queryForObject("SELECT status FROM finedge_ingestion_checkpoint WHERE run_key=? AND partition_key='ITC:2025'", String.class, runKey)).isEqualTo("DONE");
        assertThat(jdbc.queryForList("SELECT 1 FROM finedge_ingestion_checkpoint WHERE run_key=? AND partition_key='RELIANCE:2025'", runKey)).isEmpty();
        assertThat(count("finedge_daily_quote")).isEqualTo(4);
        assertThat(jdbc.queryForObject("SELECT last_success_at FROM finedge_dataset_config WHERE dataset_id='DAILY_QUOTES'", Object.class)).isNull();
        // durable recovery request
        var q = jdbc.queryForMap("SELECT * FROM finedge_retry_queue");
        assertThat(q).containsEntry("status", "PENDING").containsEntry("failure_category", "SOURCE_UNAVAILABLE").containsEntry("run_key", runKey);
        assertThat(q.get("original_run_id")).isEqualTo(run1);
        int itcHits = hits("/api/v2/daily-quotes/ITC");

        relianceDown.set(false);
        recovery.dispatch();
        long run2 = jdbc.queryForObject("SELECT max(run_id) FROM finedge_ingestion_run", Long.class);
        assertThat(run2).isGreaterThan(run1);
        assertThat(awaitRun(run2)).isEqualTo("COMPLETED");

        assertThat(count("finedge_daily_quote")).isEqualTo(8);                                    // no duplicates, nothing missing
        assertThat(hits("/api/v2/daily-quotes/ITC")).isEqualTo(itcHits);                           // committed partition was NOT re-fetched
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_batch_job_instance WHERE job_name='finedge-ingest-daily_quotes'", Long.class)).isEqualTo(1);   // same instance restarted
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_batch_job_execution e JOIN finedge_batch_job_instance i USING (job_instance_id) WHERE i.job_name='finedge-ingest-daily_quotes'", Long.class)).isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT status FROM finedge_retry_queue", String.class)).isEqualTo("SUCCEEDED");
        assertThat(jdbc.queryForObject("SELECT trigger_source||':'||attempt FROM finedge_ingestion_run WHERE run_id=?", String.class, run2)).isEqualTo("RECOVERY:2");
    }

    @Test void everyApiCallIsLogged_withoutTheToken() {
        run("ingest-stock_symbols", "FULL");
        assertThat(count("finedge_api_request_log")).isEqualTo(1);
        assertThat(jdbc.queryForList("SELECT params_redacted||coalesce(error_message,'')||endpoint FROM finedge_api_request_log", String.class).toString()).doesNotContain("testkey");
    }

    @Test void symbolAllowlistLimitsTheSymbolMasterAndTheQuoteFanOut() {
        jdbc.update("UPDATE finedge_dataset_config SET symbol_allowlist='ITC' WHERE dataset_id IN ('STOCK_SYMBOLS','DAILY_QUOTES')");
        assertThat(run("ingest-stock_symbols", "FULL")).isEqualTo("COMPLETED");
        assertThat(jdbc.queryForList("SELECT symbol FROM finedge_stock_symbol", String.class)).containsExactly("ITC");
        assertThat(awaitRun(launch("ingest-daily_quotes", "BACKFILL", Y2025))).isEqualTo("COMPLETED");
        assertThat(hits("/api/v2/daily-quotes/ITC")).isEqualTo(1);
        assertThat(hits("/api/v2/daily-quotes/RELIANCE")).isZero();       // never requested
        assertThat(jdbc.queryForList("SELECT DISTINCT symbol FROM finedge_daily_quote", String.class)).containsExactly("ITC");
    }

    @Test void allowlistedSymbolMissingFromTheSourceIsFlagged() {
        jdbc.update("UPDATE finedge_dataset_config SET symbol_allowlist='ITC,HDFCBANK' WHERE dataset_id='STOCK_SYMBOLS'");
        assertThat(run("ingest-stock_symbols", "FULL")).isEqualTo("COMPLETED");
        assertThat(jdbc.queryForList("SELECT business_key FROM finedge_data_quality_issue WHERE rule='ALLOWLISTED_SYMBOL_NOT_IN_SOURCE'", String.class)).containsExactly("HDFCBANK");
    }

    @Test void notEntitledSymbolFailsClearly_withoutBeingMistakenForBadCredentials() {
        loadReferenceData();
        ROUTES.put("/api/v2/daily-quotes/", r -> r.getRequestUrl().pathSegments().get(3).equals("RELIANCE")
                ? new MockResponse().setResponseCode(401).setBody("ER0012 - user not authorized to view this content")
                : json(quotesJson("ITC", r.getRequestUrl().queryParameter("from"), "100.125")));
        assertThat(awaitRun(launch("ingest-daily_quotes", "BACKFILL", Y2025))).isEqualTo("FAILED");
        assertThat(jdbc.queryForObject("SELECT error_summary FROM finedge_ingestion_run ORDER BY run_id DESC LIMIT 1", String.class)).contains("not entitled").contains("RELIANCE");
        assertThat(count("finedge_retry_queue")).isZero();                                          // permanent, not retried
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_alert_event WHERE alert_type='AUTHENTICATION_FAILURE'", Long.class)).isZero();
        assertThat(count("finedge_daily_quote")).isEqualTo(4);                                      // ITC partition committed before the failure
    }
}
