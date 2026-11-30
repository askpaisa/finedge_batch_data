package com.valuepicker.finedge.integration;

import com.valuepicker.finedge.recovery.AbandonedRunSupervisor;
import com.valuepicker.finedge.recovery.RetryQueueRepository;
import okhttp3.mockwebserver.MockResponse;
import org.junit.jupiter.api.Test;
import org.springframework.batch.core.*;
import org.springframework.batch.core.explore.JobExplorer;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class RecoveryIT extends AbstractIT {
    @Autowired RetryQueueRepository queue;
    @Autowired AbandonedRunSupervisor supervisor;
    @Autowired JobRepository jobRepository;
    @Autowired JobExplorer explorer;

    void idle() { for (int i = 0; i < 300; i++) { if (jdbc.queryForObject("SELECT count(*) FROM finedge_ingestion_run WHERE status='RUNNING'", Long.class) == 0) break; sleep(100); } sleep(200); }

    /** Dispatch due retries and wait, until nothing is pending/claimed. */
    void drainRecovery() {
        for (int i = 0; i < 12; i++) {
            if (jdbc.queryForObject("SELECT count(*) FROM finedge_retry_queue WHERE status IN ('PENDING','CLAIMED')", Long.class) == 0) return;
            recovery.dispatch(); idle();
        }
    }

    @Test void http5xxRetriedThenSucceedsWithinTheSameRun_noRecoveryNeeded() {
        AtomicInteger n = new AtomicInteger();
        ROUTES.put("/api/v1/stock-symbols", r -> n.incrementAndGet() < 3 ? new MockResponse().setResponseCode(502) : json("[{\"symbol\":\"ITC\"}]"));
        assertThat(run("ingest-stock_symbols", "FULL")).isEqualTo("COMPLETED");
        assertThat(n.get()).isEqualTo(3);
        assertThat(count("finedge_retry_queue")).isZero();
        assertThat(count("finedge_api_request_log")).isEqualTo(3);
    }

    @Test void exhaustedHttpRetriesCreateADurableRecoveryRequest_thenRecoveryEventuallySucceeds() {
        AtomicInteger n = new AtomicInteger();
        ROUTES.put("/api/v1/stock-symbols", r -> n.incrementAndGet() <= 4 ? new MockResponse().setResponseCode(503) : json("[{\"symbol\":\"ITC\"},{\"symbol\":\"RELIANCE\"}]"));
        assertThat(run("ingest-stock_symbols", "FULL")).isEqualTo("FAILED");                    // 3 HTTP attempts exhausted
        assertThat(jdbc.queryForMap("SELECT status, attempt_count, max_attempts FROM finedge_retry_queue")).containsEntry("status", "PENDING").containsEntry("attempt_count", 0);
        drainRecovery();                                                                          // recovery attempt 1 fails (4th call), attempt 2 succeeds
        assertThat(jdbc.queryForObject("SELECT status FROM finedge_retry_queue", String.class)).isEqualTo("SUCCEEDED");
        assertThat(count("finedge_stock_symbol")).isEqualTo(2);
    }

    @Test void recoveryAttemptsAreBoundedAndExhaustionIsVisibleAndAlerted() {
        ROUTES.put("/api/v1/stock-symbols", r -> new MockResponse().setResponseCode(500));
        assertThat(run("ingest-stock_symbols", "FULL")).isEqualTo("FAILED");
        drainRecovery();
        var q = jdbc.queryForMap("SELECT * FROM finedge_retry_queue");
        assertThat(q).containsEntry("status", "EXHAUSTED").containsEntry("attempt_count", 3).containsEntry("failure_category", "SOURCE_UNAVAILABLE");
        assertThat(jdbc.queryForObject("SELECT jsonb_array_length(error_history) FROM finedge_retry_queue", Integer.class)).isEqualTo(4);   // original failure + 3 recovery failures
        assertThat(count("finedge_ingestion_run")).isEqualTo(4);
        assertThat(hits("/api/v1/stock-symbols")).isEqualTo(12);                                  // 4 executions x 3 HTTP attempts, no more
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_alert_event WHERE alert_type='RETRY_LIMIT_EXCEEDED'", Long.class)).isEqualTo(1);
        assertThat(count("finedge_stock_symbol")).isZero();
        recovery.dispatch(); idle();
        assertThat(count("finedge_ingestion_run")).isEqualTo(4);                                  // stopped: no further automatic retries
        assertThat(jdbc.queryForList("SELECT action FROM finedge_job_recovery_log ORDER BY id", String.class)).contains("ENQUEUED", "RESTARTED", "EXHAUSTED");
    }

    @Test void administratorCanRetryAnExhaustedExecutionOnce() {
        ROUTES.put("/api/v1/stock-symbols", r -> new MockResponse().setResponseCode(500));
        run("ingest-stock_symbols", "FULL"); drainRecovery();
        long id = jdbc.queryForObject("SELECT retry_id FROM finedge_retry_queue", Long.class);
        ROUTES.put("/api/v1/stock-symbols", r -> json("[{\"symbol\":\"ITC\"}]"));
        assertThat(queue.manualRetry(id)).isEqualTo(1);
        drainRecovery();
        assertThat(jdbc.queryForObject("SELECT status FROM finedge_retry_queue", String.class)).isEqualTo("SUCCEEDED");
        assertThat(count("finedge_stock_symbol")).isEqualTo(1);
    }

    @Test void authenticationFailureIsPermanent_notRetried_andAlerted() {
        ROUTES.put("/api/v1/stock-symbols", r -> new MockResponse().setResponseCode(401).setBody("\"bad token\""));
        assertThat(run("ingest-stock_symbols", "FULL")).isEqualTo("FAILED");
        assertThat(hits("/api/v1/stock-symbols")).isEqualTo(1);
        assertThat(count("finedge_retry_queue")).isZero();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_alert_event WHERE alert_type='AUTHENTICATION_FAILURE'", Long.class)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_alert_event WHERE alert_type='PERMANENT_JOB_FAILURE'", Long.class)).isEqualTo(1);
    }

    @Test void alertsAreDeduplicatedWithinTheCooldown() {
        ROUTES.put("/api/v1/stock-symbols", r -> new MockResponse().setResponseCode(401));
        run("ingest-stock_symbols", "FULL"); run("ingest-stock_symbols", "FULL"); run("ingest-stock_symbols", "FULL");
        assertThat(jdbc.queryForObject("SELECT occurrences FROM finedge_alert_event WHERE alert_type='AUTHENTICATION_FAILURE'", Long.class)).isEqualTo(3);
        assertThat(count("finedge_alert_event")).isEqualTo(2);   // one row per alert key, not per occurrence
    }

    @Test void twoNodesCannotClaimTheSameRetry() throws Exception {
        queue.enqueue("ingest-stock_symbols", "STOCK_SYMBOLS", null, null, null, "k1", Map.of("mode", "FULL"), "SOURCE_UNAVAILABLE", 3, "0,0,0", 0, "x");
        ExecutorService pool = Executors.newFixedThreadPool(8); CyclicBarrier go = new CyclicBarrier(8);
        List<Future<Integer>> fs = new ArrayList<>();
        for (int i = 0; i < 8; i++) fs.add(pool.submit(() -> { go.await(); return queue.claimDue(5).size(); }));
        int total = 0; for (var f : fs) total += f.get();
        pool.shutdown();
        assertThat(total).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT attempt_count FROM finedge_retry_queue", Integer.class)).isEqualTo(1);
    }

    @Test void duplicateQueueEntriesForTheSameExecutionAreRejected() {
        assertThat(queue.enqueue("ingest-stock_symbols", "STOCK_SYMBOLS", null, null, null, "k1", Map.of(), "X", 3, "0", 0, "e")).isPresent();
        assertThat(queue.enqueue("ingest-stock_symbols", "STOCK_SYMBOLS", null, null, null, "k1", Map.of(), "X", 3, "0", 0, "e")).isEmpty();
    }

    @Test void abandonedClaimIsRecoveredAfterItsLeaseExpires() {
        queue.enqueue("ingest-stock_symbols", "STOCK_SYMBOLS", null, null, null, "k1", Map.of("mode", "FULL"), "X", 3, "0,0,0", 0, "e");
        assertThat(queue.claimDue(1)).hasSize(1);
        assertThat(queue.claimDue(1)).isEmpty();                                  // held by a live lease
        jdbc.update("UPDATE finedge_retry_queue SET lease_expires_at = now() - interval '1 minute', lock_owner='dead-pod'");   // owner pod died
        assertThat(queue.claimDue(1)).hasSize(1);
    }

    /**
     * Reproduces exactly what a SIGKILL/OOM leaves behind: a Spring Batch execution stuck in STARTED, a RUNNING run row whose lease
     * has expired, and committed data from an earlier attempt. Recovery must repair the metadata, queue a restart of the SAME job
     * instance and finish the work without duplicates.
     */
    @Test void podLossIsDetectedByLeaseExpiry_andTheSameJobInstanceIsRestarted() throws Exception {
        String today = LocalDate.now().toString();
        Map<String, String> params = new TreeMap<>(Map.of("mode", "FULL", "from", today, "to", today, "dataset", "STOCK_SYMBOLS"));
        JobParametersBuilder b = new JobParametersBuilder(); params.forEach((k, v) -> b.addString(k, v, true)); b.addString("runKey", "crashed-key", true); b.addLong("runId", 999L, false);
        JobExecution je = jobRepository.createJobExecution("finedge-ingest-stock_symbols", b.toJobParameters());
        je.setStatus(BatchStatus.STARTED); je.setStartTime(java.time.LocalDateTime.now()); jobRepository.update(je);
        jdbc.update("""
                INSERT INTO finedge_ingestion_run (job_id, dataset_id, job_type, mode, run_key, trigger_source, params, status, owner_id, heartbeat_at, lease_expires_at, batch_job_instance_id, batch_job_execution_id)
                VALUES ('ingest-stock_symbols','STOCK_SYMBOLS','INGESTION','FULL','crashed-key','SCHEDULE', ?::jsonb, 'RUNNING','dead-pod', now() - interval '5 minutes', now() - interval '3 minutes', ?, ?)""",
                new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(params), je.getJobInstance().getInstanceId(), je.getId());

        supervisor.sweep();

        assertThat(jdbc.queryForObject("SELECT status FROM finedge_ingestion_run WHERE run_key='crashed-key'", String.class)).isEqualTo("ABANDONED");
        assertThat(explorer.getJobExecution(je.getId()).getStatus()).isEqualTo(BatchStatus.FAILED);         // metadata repaired through JobRepository
        var q = jdbc.queryForMap("SELECT * FROM finedge_retry_queue");
        assertThat(q).containsEntry("failure_category", "POD_LOSS").containsEntry("status", "PENDING").containsEntry("run_key", "crashed-key");
        assertThat(q.get("batch_job_execution_id")).isEqualTo(je.getId());

        recovery.dispatch(); idle();

        assertThat(jdbc.queryForObject("SELECT status FROM finedge_retry_queue", String.class)).isEqualTo("SUCCEEDED");
        assertThat(count("finedge_stock_symbol")).isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_batch_job_instance WHERE job_name='finedge-ingest-stock_symbols'", Long.class)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_batch_job_execution", Long.class)).isEqualTo(2);       // original + restart
    }

    @Test void aRunHeldByALivePodIsNeverTouchedBySupervisors() {
        jdbc.update("""
                INSERT INTO finedge_ingestion_run (job_id, dataset_id, job_type, mode, run_key, trigger_source, status, owner_id, heartbeat_at, lease_expires_at)
                VALUES ('ingest-holidays','HOLIDAYS','INGESTION','FULL','live-key','SCHEDULE','RUNNING','other-live-pod', now(), now() + interval '60 seconds')""");
        supervisor.sweep();
        assertThat(jdbc.queryForObject("SELECT status FROM finedge_ingestion_run WHERE run_key='live-key'", String.class)).isEqualTo("RUNNING");
        assertThat(count("finedge_retry_queue")).isZero();
    }

    @Test void onlyOneSupervisorWinsAnAbandonedRun() throws Exception {
        jdbc.update("""
                INSERT INTO finedge_ingestion_run (job_id, dataset_id, job_type, mode, run_key, trigger_source, params, status, owner_id, lease_expires_at)
                VALUES ('ingest-holidays','HOLIDAYS','INGESTION','FULL','race-key','SCHEDULE','{"mode":"FULL"}','RUNNING','dead', now() - interval '1 minute')""");
        long id = jdbc.queryForObject("SELECT run_id FROM finedge_ingestion_run WHERE run_key='race-key'", Long.class);
        com.valuepicker.finedge.persistence.RunRepository runs = new com.valuepicker.finedge.persistence.RunRepository(jdbc, new com.fasterxml.jackson.databind.ObjectMapper(), new com.valuepicker.finedge.config.FinedgeProperties());
        ExecutorService pool = Executors.newFixedThreadPool(6); CyclicBarrier go = new CyclicBarrier(6); List<Future<Boolean>> fs = new ArrayList<>();
        for (int i = 0; i < 6; i++) fs.add(pool.submit(() -> { go.await(); return runs.claimAbandoned(id); }));
        int wins = 0; for (var f : fs) if (f.get()) wins++;
        pool.shutdown();
        assertThat(wins).isEqualTo(1);
    }

    @Test void userStopIsNotRecoveredAutomatically() throws Exception {
        ROUTES.put("/api/v1/stock-symbols", r -> json("[{\"symbol\":\"ITC\"}]").setBodyDelay(1500, TimeUnit.MILLISECONDS));
        long id = launch("ingest-stock_symbols", "FULL");
        for (int i = 0; i < 50 && jdbc.queryForObject("SELECT batch_job_execution_id FROM finedge_ingestion_run WHERE run_id=?", Long.class, id) == null; i++) sleep(50);
        runService.requestStop(id, "USER");
        awaitRun(id); idle();
        assertThat(count("finedge_retry_queue")).isZero();
    }
}
