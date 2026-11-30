package com.valuepicker.finedge.integration;

import com.valuepicker.finedge.reconciliation.ReconciliationService;
import okhttp3.mockwebserver.MockResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.LocalDate;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class ReconciliationIT extends AbstractIT {
    @Autowired ReconciliationService reconciliation;
    static final Map<String, String> Y2025 = Map.of("from", "2025-01-01", "to", "2025-12-31");
    static final LocalDate F = LocalDate.of(2025, 1, 1), T = LocalDate.of(2025, 12, 31);

    void seedQuotes() {
        loadReferenceData();
        assertThat(awaitRun(launch("ingest-daily_quotes", "BACKFILL", Y2025))).isEqualTo("COMPLETED");
        assertThat(count("finedge_daily_quote")).isEqualTo(8);
    }
    void idle() { for (int i = 0; i < 300; i++) { if (jdbc.queryForObject("SELECT count(*) FROM finedge_ingestion_run WHERE status='RUNNING'", Long.class) == 0) break; sleep(100); } sleep(200); }

    long reconcile(String dataset, String repairMode) {
        var r = reconciliation.execute(dataset, F, T, null, repairMode, null);
        awaitRun(r.runId());
        return jdbc.queryForObject("SELECT recon_run_id FROM finedge_reconciliation_run WHERE run_key=?", Long.class, r.runKey());
    }
    Map<String, Object> rr(long id) { return jdbc.queryForMap("SELECT * FROM finedge_reconciliation_run WHERE recon_run_id=?", id); }
    long disc(long run, String type) { return jdbc.queryForObject("SELECT count(*) FROM finedge_reconciliation_discrepancy WHERE recon_run_id=? AND difference_type=?", Long.class, run, type); }

    @Test void identicalDataReportsACompleteVerifiedMatch() {
        seedQuotes();
        long id = reconcile("DAILY_QUOTES", null);
        assertThat(rr(id)).containsEntry("status", "COMPLETED").containsEntry("matched", 8L).containsEntry("missing", 0L).containsEntry("changed", 0L)
                .containsEntry("unresolved", 0L).containsEntry("partitions_total", 2).containsEntry("partitions_verified", 2);
        assertThat(count("finedge_reconciliation_discrepancy")).isZero();
    }

    @Test void detectsMissingAndChangedRecords_reportOnlyDoesNotTouchData() throws Exception {
        seedQuotes();
        jdbc.update("DELETE FROM finedge_daily_quote WHERE symbol='ITC' AND quote_date='2025-11-02'");
        jdbc.update("UPDATE finedge_daily_quote SET close=999 WHERE symbol='RELIANCE' AND quote_date='2025-11-03'");   // stored record_hash is now stale/lying
        long id = reconcile("DAILY_QUOTES", null);
        assertThat(rr(id)).containsEntry("status", "COMPLETED").containsEntry("missing", 1L).containsEntry("changed", 1L).containsEntry("repaired", 0L).containsEntry("unresolved", 2L);
        var d = jdbc.queryForMap("SELECT * FROM finedge_reconciliation_discrepancy WHERE difference_type='VALUE_MISMATCH'");
        assertThat(d.get("business_key")).isEqualTo("RELIANCE|2025-11-03");
        assertThat(java.util.Arrays.asList((String[]) ((java.sql.Array) d.get("changed_fields")).getArray())).containsExactly("close");
        assertThat(d).containsEntry("repair_eligible", true).containsEntry("repair_status", "NONE").containsEntry("severity", "MEDIUM");
        assertThat(count("finedge_daily_quote")).isEqualTo(7);                                    // untouched
        assertThat(jdbc.queryForObject("SELECT close FROM finedge_daily_quote WHERE symbol='RELIANCE' AND quote_date='2025-11-03'", java.math.BigDecimal.class)).isEqualByComparingTo("999");
    }

    @Test void autoRepairSafeFixesBothThroughTheIngestionWriter_andVerifiesTheResult() {
        seedQuotes();
        jdbc.update("DELETE FROM finedge_daily_quote WHERE symbol='ITC' AND quote_date='2025-11-02'");
        jdbc.update("UPDATE finedge_daily_quote SET close=999 WHERE symbol='RELIANCE' AND quote_date='2025-11-03'");
        jdbc.update("UPDATE finedge_dataset_config SET watermark_date='2026-01-01' WHERE dataset_id='DAILY_QUOTES'");
        jdbc.update("UPDATE finedge_reconciliation_config SET auto_repair_max_ratio=0.5 WHERE dataset_id='DAILY_QUOTES'");
        long id = reconcile("DAILY_QUOTES", "AUTO_REPAIR_SAFE");
        assertThat(rr(id)).containsEntry("repaired", 2L).containsEntry("repair_failed", 0L).containsEntry("unresolved", 0L);
        assertThat(count("finedge_daily_quote")).isEqualTo(8);
        assertThat(jdbc.queryForObject("SELECT close FROM finedge_daily_quote WHERE symbol='RELIANCE' AND quote_date='2025-11-03'", java.math.BigDecimal.class)).isEqualByComparingTo("100.125");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_reconciliation_repair WHERE verified AND outcome='SUCCESS'", Long.class)).isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_reconciliation_discrepancy WHERE repair_status='REPAIRED' AND resolved_at IS NOT NULL", Long.class)).isEqualTo(2);
        // repair must never disturb normal incremental state
        assertThat(jdbc.queryForObject("SELECT watermark_date FROM finedge_dataset_config WHERE dataset_id='DAILY_QUOTES'", LocalDate.class)).isEqualTo(LocalDate.of(2026, 1, 1));
        assertThat(reconcile("DAILY_QUOTES", null)).isGreaterThan(id);
        assertThat(rr(jdbc.queryForObject("SELECT max(recon_run_id) FROM finedge_reconciliation_run", Long.class))).containsEntry("matched", 8L).containsEntry("unresolved", 0L);
    }

    @Test void manualApprovalWaitsForAnAdministrator() {
        seedQuotes();
        jdbc.update("DELETE FROM finedge_daily_quote WHERE symbol='ITC' AND quote_date='2025-11-02'");
        long id = reconcile("DAILY_QUOTES", "MANUAL_APPROVAL");
        assertThat(count("finedge_daily_quote")).isEqualTo(7);
        long did = jdbc.queryForObject("SELECT discrepancy_id FROM finedge_reconciliation_discrepancy WHERE recon_run_id=?", Long.class, id);
        assertThat(jdbc.queryForObject("SELECT repair_status FROM finedge_reconciliation_discrepancy WHERE discrepancy_id=?", String.class, did)).isEqualTo("PENDING_APPROVAL");
        assertThat(reconciliation.repair(did)).isEqualTo("SUCCESS");
        assertThat(count("finedge_daily_quote")).isEqualTo(8);
        assertThat(jdbc.queryForObject("SELECT repair_status FROM finedge_reconciliation_discrepancy WHERE discrepancy_id=?", String.class, did)).isEqualTo("REPAIRED");
        assertThat(rr(id)).containsEntry("repaired", 1L).containsEntry("unresolved", 0L);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> reconciliation.repair(did)).hasMessageContaining("Already repaired");
    }

    @Test void safetyBrakeStopsMassAutomaticRepairWhenTheDifferenceIsTooLarge() {
        seedQuotes();
        jdbc.update("DELETE FROM finedge_daily_quote WHERE symbol='ITC'");            // 4 of 4 records in the ITC partition missing = 100%
        long id = reconcile("DAILY_QUOTES", "AUTO_REPAIR_SAFE");
        assertThat(rr(id)).containsEntry("missing", 4L).containsEntry("repaired", 0L).containsEntry("unresolved", 4L);
        assertThat(count("finedge_daily_quote")).isEqualTo(4);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_reconciliation_discrepancy WHERE repair_status='SKIPPED'", Long.class)).isEqualTo(4);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_alert_event WHERE alert_type='HIGH_DISCREPANCY_COUNT'", Long.class)).isEqualTo(1);
    }

    @Test void extraDatabaseRecordsAreReportedButNeverDeleted_evenInAutoRepairMode() {
        loadReferenceData();
        jdbc.update("INSERT INTO finedge_stock_symbol (symbol, name, record_hash) VALUES ('GHOST','Ghost Ltd','x')");
        long id = reconcile("STOCK_SYMBOLS", "AUTO_REPAIR_SAFE");
        assertThat(rr(id)).containsEntry("extra", 1L).containsEntry("unresolved", 1L).containsEntry("matched", 2L);
        assertThat(jdbc.queryForMap("SELECT repair_eligible, repair_status, difference_type FROM finedge_reconciliation_discrepancy"))
                .containsEntry("difference_type", "EXTRA_IN_DB").containsEntry("repair_eligible", false).containsEntry("repair_status", "NONE");
        assertThat(count("finedge_stock_symbol")).isEqualTo(3);
        long did = jdbc.queryForObject("SELECT discrepancy_id FROM finedge_reconciliation_discrepancy", Long.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> reconciliation.repair(did)).hasMessageContaining("not eligible");
    }

    @Test void extraRecordDetectionIsOffUntilTheSourceIsProvenComplete() {
        seedQuotes();
        jdbc.update("INSERT INTO finedge_daily_quote (symbol, quote_date, record_hash) VALUES ('ITC','2025-06-01','x')");
        assertThat(rr(reconcile("DAILY_QUOTES", null))).containsEntry("extra", 0L).containsEntry("status", "COMPLETED");
        jdbc.update("UPDATE finedge_reconciliation_config SET detect_extra_records=TRUE WHERE dataset_id='DAILY_QUOTES'");
        assertThat(rr(reconcile("DAILY_QUOTES", null))).containsEntry("extra", 1L);
    }

    @Test void emptySourceAgainstPopulatedTableIsUnverifiable_neverAMatch_neverADeletion() {
        loadReferenceData();
        ROUTES.put("/api/v1/stock-symbols", r -> json("[]"));
        long id = reconcile("STOCK_SYMBOLS", "AUTO_REPAIR_SAFE");
        assertThat(rr(id)).containsEntry("status", "PARTIAL").containsEntry("partitions_unverifiable", 1).containsEntry("partitions_verified", 0).containsEntry("matched", 0L);
        assertThat(jdbc.queryForObject("SELECT status FROM finedge_reconciliation_result WHERE recon_run_id=?", String.class, id)).isEqualTo("UNVERIFIABLE");
        assertThat(count("finedge_reconciliation_discrepancy")).isZero();
        assertThat(count("finedge_stock_symbol")).isEqualTo(2);
    }

    @Test void source404IsUnverifiable() {
        seedQuotes();
        ROUTES.put("/api/v2/daily-quotes/", r -> new MockResponse().setResponseCode(404).setBody("\"nope\""));
        assertThat(rr(reconcile("DAILY_QUOTES", "AUTO_REPAIR_SAFE"))).containsEntry("status", "PARTIAL").containsEntry("partitions_unverifiable", 2).containsEntry("partitions_verified", 0);
        assertThat(count("finedge_daily_quote")).isEqualTo(8);
    }

    @Test void invalidAndConflictingSourceRecordsAreFlaggedNotRepaired() {
        seedQuotes();
        ROUTES.put("/api/v2/daily-quotes/", r -> json("{\"price\":[{\"quotes_date\":\"2025-11-02\",\"close\":100.125,\"open\":100.5,\"high\":101,\"low\":99.25,\"prev_close\":99,\"change_pct\":1.13,\"volume\":2000}," +
                "{\"quotes_date\":\"garbage\",\"close\":1},{\"quotes_date\":\"2025-11-03\",\"close\":1},{\"quotes_date\":\"2025-11-03\",\"close\":2}]}"));
        long id = reconcile("DAILY_QUOTES", "AUTO_REPAIR_SAFE");
        assertThat(disc(id, "INVALID_SOURCE")).isEqualTo(4);   // per symbol (2): 1 unparseable + 1 conflicting duplicate key
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_reconciliation_discrepancy WHERE difference_type='INVALID_SOURCE' AND repair_eligible", Long.class)).isZero();
    }

    @Test void sourceFailureMidRunNeverLooksCompleteAndResumesWithoutRefetchingFinishedPartitions() {
        seedQuotes();
        AtomicBoolean down = new AtomicBoolean(true);
        ROUTES.put("/api/v2/daily-quotes/", r -> {
            String sym = r.getRequestUrl().pathSegments().get(3);
            return sym.equals("RELIANCE") && down.get() ? new MockResponse().setResponseCode(500) : json(quotesJson(sym, r.getRequestUrl().queryParameter("from"), "100.125"));
        });
        var r = reconciliation.execute("DAILY_QUOTES", F, T, null, null, null);
        assertThat(awaitRun(r.runId())).isEqualTo("FAILED");
        long id = jdbc.queryForObject("SELECT recon_run_id FROM finedge_reconciliation_run WHERE run_key=?", Long.class, r.runKey());
        assertThat(rr(id)).containsEntry("status", "FAILED").containsEntry("partitions_verified", 0);   // not COMPLETED, no "0 discrepancies" verdict
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_reconciliation_result WHERE recon_run_id=?", Long.class, id)).isEqualTo(1);   // ITC partition preserved
        assertThat(jdbc.queryForObject("SELECT status FROM finedge_retry_queue", String.class)).isEqualTo("PENDING");
        int itc = hits("/api/v2/daily-quotes/ITC");

        down.set(false);
        recovery.dispatch(); idle();
        assertThat(rr(id)).containsEntry("status", "COMPLETED").containsEntry("partitions_verified", 2).containsEntry("matched", 8L);
        assertThat(hits("/api/v2/daily-quotes/ITC")).isEqualTo(itc);                       // resumed from the safe checkpoint
        assertThat(jdbc.queryForObject("SELECT status FROM finedge_retry_queue", String.class)).isEqualTo("SUCCEEDED");
    }

    @Test void exhaustedReconciliationRetriesAreMarkedFailedAndAlerted() {
        seedQuotes();
        ROUTES.put("/api/v2/daily-quotes/", r -> new MockResponse().setResponseCode(500));
        var r = reconciliation.execute("DAILY_QUOTES", F, T, null, null, null);
        awaitRun(r.runId());
        for (int i = 0; i < 8; i++) { recovery.dispatch(); idle(); }
        assertThat(jdbc.queryForObject("SELECT status FROM finedge_reconciliation_run", String.class)).isEqualTo("FAILED");
        assertThat(jdbc.queryForObject("SELECT status FROM finedge_retry_queue", String.class)).isEqualTo("EXHAUSTED");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_alert_event WHERE alert_type='RECONCILIATION_FAILURE'", Long.class)).isEqualTo(1);
    }

    @Test void reconciliationRunsWhileDailyIngestionIsRunning() {
        seedQuotes();
        ROUTES.put("/api/v1/corporate-actions/all", r -> json("[]").setBodyDelay(1200, java.util.concurrent.TimeUnit.MILLISECONDS));
        long ingest = launch("ingest-corporate_actions", "INCREMENTAL");
        var rec = reconciliation.execute("DAILY_QUOTES", F, T, null, null, null);
        assertThat(awaitRun(rec.runId())).isEqualTo("COMPLETED");
        assertThat(jdbc.queryForObject("SELECT status FROM finedge_ingestion_run WHERE run_id=?", String.class, ingest)).isIn("RUNNING", "COMPLETED");
        assertThat(awaitRun(ingest)).isEqualTo("COMPLETED");
    }

    @Test void reportDrillDownAndConfigAreAvailable() {
        seedQuotes();
        jdbc.update("DELETE FROM finedge_daily_quote WHERE symbol='ITC' AND quote_date='2025-11-02'");
        long id = reconcile("DAILY_QUOTES", null);
        assertThat(jdbc.queryForList("SELECT business_key FROM finedge_reconciliation_discrepancy WHERE recon_run_id=? AND difference_type='MISSING_IN_DB'", String.class, id)).containsExactly("ITC|2025-11-02");
        var cfg = reconciliation.updateConfig("DAILY_QUOTES", Map.of("repair_mode", "MANUAL_APPROVAL", "window_days", 90));
        assertThat(cfg).containsEntry("repair_mode", "MANUAL_APPROVAL").containsEntry("window_days", 90);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_audit_log WHERE action='RECONCILIATION_CONFIG_UPDATE'", Long.class)).isEqualTo(1);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> reconciliation.updateConfig("DAILY_QUOTES", Map.of("repair_mode", "DELETE_EVERYTHING"))).hasMessageContaining("repair_mode");
    }
}
