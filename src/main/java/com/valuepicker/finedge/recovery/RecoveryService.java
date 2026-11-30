package com.valuepicker.finedge.recovery;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.valuepicker.finedge.batch.RunFinishedEvent;
import com.valuepicker.finedge.batch.RunService;
import com.valuepicker.finedge.batch.RunService.LaunchRequest;
import com.valuepicker.finedge.config.FinedgeProperties;
import com.valuepicker.finedge.exception.FinedgeExceptions.*;
import com.valuepicker.finedge.monitoring.AlertService;
import com.valuepicker.finedge.monitoring.FinedgeMetrics;
import com.valuepicker.finedge.persistence.ConfigRepository;
import com.valuepicker.finedge.persistence.DatasetSettings;
import com.valuepicker.finedge.persistence.Tx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;

/**
 * Layer 3: durable failed-execution recovery. A failed run becomes a row in finedge_retry_queue; the dispatcher restarts the SAME
 * Spring Batch job instance (same identifying parameters/runKey) so it resumes from committed checkpoints. Delays/attempts are per dataset.
 */
@Service
public class RecoveryService {
    private static final Logger log = LoggerFactory.getLogger(RecoveryService.class);
    private final RetryQueueRepository queue; private final ConfigRepository config; private final RunService runService; private final FinedgeProperties props;
    private final AlertService alerts; private final FinedgeMetrics metrics; private final ObjectMapper mapper; private final Tx tx;

    public RecoveryService(RetryQueueRepository queue, ConfigRepository config, RunService runService, FinedgeProperties props, AlertService alerts,
                           FinedgeMetrics metrics, ObjectMapper mapper, Tx tx) {
        this.queue = queue; this.config = config; this.runService = runService; this.props = props; this.alerts = alerts; this.metrics = metrics; this.mapper = mapper; this.tx = tx;
    }

    /** Invoked synchronously when any run finishes. */
    @EventListener
    public void onRunFinished(RunFinishedEvent e) {
        try {
            tx.requiresNew(() -> handle(e));
        } catch (RuntimeException ex) {
            log.error("Recovery bookkeeping failed for run {}: {}", e.runId(), ex.toString());
        }
    }

    void handle(RunFinishedEvent e) {
        var claimed = queue.findClaimed(e.jobId(), e.runKey());
        switch (e.status()) {
            case "COMPLETED" -> {
                claimed.ifPresent(c -> { long id = ((Number) c.get("retry_id")).longValue(); queue.succeed(id); queue.log(e.runId(), id, e.jobId(), "RECOVERED", "Restarted run completed", "system"); });
                alerts.resolve(AlertService.Type.PERMANENT_JOB_FAILURE, e.jobId());
            }
            case "STOPPED" -> {
                if ("USER".equals(e.stopReason())) { claimed.ifPresent(c -> queue.cancel(((Number) c.get("retry_id")).longValue())); return; }
                failure(e, claimed, 1);   // SHUTDOWN / MAX_DURATION: resume soon
            }
            case "FAILED" -> failure(e, claimed, -1);
            default -> { /* REJECTED / CANCELLED: nothing to recover */ }
        }
    }

    /** @param firstDelayOverride minutes for the first delay, or -1 to use the policy */
    private void failure(RunFinishedEvent e, java.util.Optional<Map<String, Object>> claimed, int firstDelayOverride) {
        String msg = e.message() == null ? e.category() : e.message();
        if (claimed.isPresent()) {
            Map<String, Object> c = claimed.get();
            long id = ((Number) c.get("retry_id")).longValue(); int n = ((Number) c.get("attempt_count")).intValue(), max = ((Number) c.get("max_attempts")).intValue();
            if (!e.retryable()) { permanent(e, id, "Non-retryable failure: " + msg); return; }
            if (n >= max) { permanent(e, id, "Retry limit exceeded after " + n + " recovery attempts: " + msg); return; }
            List<Integer> delays = ConfigRepository.parseDelays((String) c.get("delays_minutes"));
            queue.reschedule(id, delays.get(Math.min(n, delays.size() - 1)), e.category(), msg);
            queue.log(e.runId(), id, e.jobId(), "RETRY_FAILED", "attempt " + n + "/" + max + " failed: " + msg, "system");
            return;
        }
        if (!props.getRecovery().isEnabled()) { permanentNoQueue(e, "Automatic recovery disabled: " + msg); return; }
        if (!e.retryable()) { permanentNoQueue(e, "Non-retryable failure (" + e.category() + "): " + msg); return; }
        DatasetSettings s = config.dataset(e.datasetId());
        int max = s.recoveryMaxAttempts();
        String delaysCsv = String.join(",", s.recoveryDelaysMinutes().stream().map(String::valueOf).toList());
        int first = firstDelayOverride > 0 ? firstDelayOverride : s.recoveryDelaysMinutes().get(0);
        var id = queue.enqueue(e.jobId(), e.datasetId(), e.runId(), e.batchInstanceId(), e.batchExecutionId(), e.runKey(), e.params(), e.category(), max, delaysCsv, first, msg);
        id.ifPresent(i -> queue.log(e.runId(), i, e.jobId(), "ENQUEUED", "category=" + e.category() + " firstRetryInMin=" + first, "system"));
    }

    private void permanent(RunFinishedEvent e, long retryId, String reason) {
        queue.exhaust(retryId, e.category(), reason);
        queue.log(e.runId(), retryId, e.jobId(), "EXHAUSTED", reason, "system");
        metrics.permanentFailure(e.jobId());
        alerts.raise(AlertService.Type.RETRY_LIMIT_EXCEEDED, e.jobId(), "CRITICAL", e.jobId() + ": " + reason);
        if ("RECONCILIATION".equals(e.jobType())) alerts.raise(AlertService.Type.RECONCILIATION_FAILURE, e.datasetId(), "CRITICAL", reason);
    }

    private void permanentNoQueue(RunFinishedEvent e, String reason) {
        queue.log(e.runId(), null, e.jobId(), "PERMANENT_FAILURE", reason, "system");
        metrics.permanentFailure(e.jobId());
        alerts.raise(AlertService.Type.PERMANENT_JOB_FAILURE, e.jobId(), "CRITICAL", e.jobId() + ": " + reason);
        if ("RECONCILIATION".equals(e.jobType())) alerts.raise(AlertService.Type.RECONCILIATION_FAILURE, e.datasetId(), "CRITICAL", reason);
    }

    /** Called by schedulers when a prerequisite dataset isn't ready: wait-and-retry through the same durable queue. */
    public void enqueueDependencyWait(String jobId, String datasetId, Map<String, String> params, String message) {
        String runKey = params.getOrDefault("runKey", java.util.UUID.randomUUID().toString());
        queue.enqueue(jobId, datasetId, null, null, null, runKey, params, "DEPENDENCY", 5, "5,10,20,30,60", 5, message)
                .ifPresent(id -> queue.log(null, id, jobId, "DEPENDENCY_WAIT", message, "system"));
        alerts.raise(AlertService.Type.DEPENDENCY_UNMET, jobId, "WARN", message);
    }

    @Scheduled(fixedDelayString = "${finedge.recovery.dispatch-interval:PT30S}", initialDelayString = "${finedge.recovery.initial-delay:PT20S}")
    public void dispatch() {
        if (!props.getRecovery().isEnabled()) return;
        List<Map<String, Object>> due;
        try { due = queue.claimDue(5); } catch (RuntimeException ex) { log.warn("retry claim failed: {}", ex.toString()); return; }
        for (Map<String, Object> item : due) dispatchOne(item);
    }

    @SuppressWarnings("unchecked")
    void dispatchOne(Map<String, Object> item) {
        long id = ((Number) item.get("retry_id")).longValue(); String jobId = (String) item.get("job_id");
        if (!props.runsDataset((String) item.get("dataset_id"))) {   // left over from before the instance was narrowed: cancel instead of retrying forever
            queue.cancelClaimed(id, "Dataset not enabled on this instance (FINEDGE_ENABLED_DATASETS)");
            return;
        }
        int attempt = ((Number) item.get("attempt_count")).intValue();
        try {
            Map<String, String> params = mapper.readValue(item.get("job_parameters").toString(), new TypeReference<Map<String, String>>() {});
            Long parent = item.get("original_run_id") == null ? null : ((Number) item.get("original_run_id")).longValue();
            metrics.recoveryAttempt(jobId);
            var res = runService.launch(new LaunchRequest(jobId, (String) item.get("run_key"), parent, attempt + 1, "RECOVERY", params));
            queue.log(res.runId(), id, jobId, "RESTARTED", "recovery attempt " + attempt + " launched as run " + res.runId(), "system");
        } catch (ConflictException ex) {
            queue.release(id, 1, ex.getMessage());
        } catch (DependencyUnmetException ex) {
            queue.release(id, 5, ex.getMessage());
        } catch (Exception ex) {
            log.error("Cannot dispatch retry {}: {}", id, ex.toString());
            queue.exhaust(id, "DISPATCH_ERROR", ex.toString());
            alerts.raise(AlertService.Type.RETRY_LIMIT_EXCEEDED, jobId, "CRITICAL", "Retry " + id + " could not be dispatched: " + ex);
        }
    }
}
