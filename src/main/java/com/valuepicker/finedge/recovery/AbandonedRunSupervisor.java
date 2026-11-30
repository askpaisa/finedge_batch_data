package com.valuepicker.finedge.recovery;

import com.valuepicker.finedge.batch.RunFinishedEvent;
import com.valuepicker.finedge.monitoring.AlertService;
import com.valuepicker.finedge.persistence.RunRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.*;
import org.springframework.batch.core.explore.JobExplorer;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Map;

/**
 * Pod-loss recovery. A run whose heartbeat lease expired belongs to a dead worker (OOM, eviction, node loss, SIGKILL).
 * Exactly one supervisor wins the atomic claim (RUNNING -> ABANDONED). It then does the ONE documented metadata repair that
 * Spring Batch requires before a restart: marks the stale STARTED job/step executions FAILED through JobRepository (never raw SQL),
 * and queues a restart of the same job instance. Runs still held by a live lease are never touched, so a new pod starting
 * does not fail other pods' work.
 */
@Service
public class AbandonedRunSupervisor {
    private static final Logger log = LoggerFactory.getLogger(AbandonedRunSupervisor.class);
    private final RunRepository runs; private final JobExplorer explorer; private final JobRepository jobRepository;
    private final ApplicationEventPublisher events; private final RetryQueueRepository queue; private final AlertService alerts;

    public AbandonedRunSupervisor(RunRepository runs, JobExplorer explorer, JobRepository jobRepository, ApplicationEventPublisher events,
                                  RetryQueueRepository queue, AlertService alerts) {
        this.runs = runs; this.explorer = explorer; this.jobRepository = jobRepository; this.events = events; this.queue = queue; this.alerts = alerts;
    }

    @Scheduled(fixedDelayString = "${finedge.recovery.supervisor-interval:PT60S}", initialDelayString = "${finedge.recovery.initial-delay:PT30S}")
    public void sweep() {
        for (Map<String, Object> run : runs.expiredRuns()) {
            try { recover(run); } catch (RuntimeException e) { log.error("Abandoned-run recovery failed for {}: {}", run.get("run_id"), e.toString()); }
        }
    }

    public void recover(Map<String, Object> run) {
        long runId = ((Number) run.get("run_id")).longValue();
        if (runs.ownerId().equals(run.get("owner_id"))) { runs.heartbeat(); return; }   // our own run (stalled heartbeat): renew, never abandon live local work
        if (!runs.claimAbandoned(runId)) return;   // another pod won
        Long instId = (Long) run.get("batch_job_instance_id"), exId = (Long) run.get("batch_job_execution_id");
        String jobId = (String) run.get("job_id");
        if (exId != null) repairBatchMetadata(exId);
        queue.log(runId, null, jobId, "ABANDONED_DETECTED", "lease expired; previous owner " + run.get("owner_id"), "system");
        alerts.raise(AlertService.Type.POD_LOSS_RECOVERY, jobId, "WARN", "Run " + runId + " abandoned by " + run.get("owner_id") + "; queued for restart");
        @SuppressWarnings("unchecked") Map<String, String> params = new java.util.TreeMap<>();
        Object p = run.get("params");
        try { params.putAll(new com.fasterxml.jackson.databind.ObjectMapper().readValue(p.toString(), new com.fasterxml.jackson.core.type.TypeReference<Map<String, String>>() {})); }
        catch (Exception e) { throw new IllegalStateException(e); }
        events.publishEvent(new RunFinishedEvent(runId, jobId, (String) run.get("dataset_id"), (String) run.get("job_type"), (String) run.get("run_key"),
                "FAILED", "POD_LOSS", true, "Worker lease expired (pod lost)", params, instId, exId, null));
    }

    /** Spring Batch refuses to restart an execution still marked STARTED; flip it to FAILED the supported way. */
    void repairBatchMetadata(long executionId) {
        JobExecution je = explorer.getJobExecution(executionId);
        if (je == null || !je.getStatus().isRunning()) return;
        LocalDateTime now = LocalDateTime.now();
        for (StepExecution se : je.getStepExecutions()) {
            if (se.getStatus().isRunning()) {
                se.setStatus(BatchStatus.FAILED);
                se.setExitStatus(ExitStatus.FAILED.addExitDescription("Abandoned: worker lease expired"));
                se.setEndTime(now);
                jobRepository.update(se);
            }
        }
        je.setStatus(BatchStatus.FAILED);
        je.setExitStatus(ExitStatus.FAILED.addExitDescription("Abandoned: worker lease expired"));
        je.setEndTime(now);
        jobRepository.update(je);
        log.warn("Repaired Spring Batch metadata for abandoned job execution {}", executionId);
    }
}
