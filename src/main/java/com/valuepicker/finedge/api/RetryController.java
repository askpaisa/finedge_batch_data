package com.valuepicker.finedge.api;

import com.valuepicker.finedge.audit.AuditService;
import com.valuepicker.finedge.exception.FinedgeExceptions.ConflictException;
import com.valuepicker.finedge.recovery.RetryQueueRepository;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.web.bind.annotation.*;

import java.time.OffsetDateTime;
import java.util.*;

@RestController
@RequestMapping("/api/v1/finedge")
@Tag(name = "Recovery")
public class RetryController {
    private final ReadModel rm; private final RetryQueueRepository queue; private final AuditService audit;
    public RetryController(ReadModel rm, RetryQueueRepository queue, AuditService audit) { this.rm = rm; this.queue = queue; this.audit = audit; }

    @GetMapping("/retries")
    public Page<Map<String, Object>> list(@RequestParam(required = false) String job, @RequestParam(required = false) String dataset, @RequestParam(required = false) String status,
                                          @RequestParam(required = false) String failureType, @RequestParam(required = false) OffsetDateTime from, @RequestParam(required = false) OffsetDateTime to,
                                          @RequestParam(defaultValue = "0") int page, @RequestParam(defaultValue = "50") int size) {
        return rm.page("SELECT retry_id, job_id, dataset_id, original_run_id, batch_job_instance_id, batch_job_execution_id, run_key, failure_category, attempt_count, max_attempts, next_retry_at, last_error, status, lock_owner, lease_expires_at, created_at, updated_at, completed_at",
                "FROM finedge_retry_queue", new ReadModel.Q().eq("job_id", job).eq("dataset_id", dataset == null ? null : dataset.toUpperCase()).eq("status", status == null ? null : status.toUpperCase())
                        .eq("failure_category", failureType == null ? null : failureType.toUpperCase()).cond("created_at >= ?", from).cond("created_at <= ?", to), "retry_id DESC", page, size);
    }

    @GetMapping("/retries/{retryId}")
    public Map<String, Object> get(@PathVariable long retryId) {
        Map<String, Object> r = new LinkedHashMap<>(rm.one("SELECT * FROM finedge_retry_queue WHERE retry_id=?", "Retry " + retryId, retryId));
        r.put("recovery_log", rm.list("SELECT action, detail, actor, run_id, created_at FROM finedge_job_recovery_log WHERE retry_id=? ORDER BY id", retryId));
        return r;
    }

    @PostMapping("/retries/{retryId}/retry")
    public Map<String, Object> retry(@PathVariable long retryId) {
        rm.one("SELECT 1 FROM finedge_retry_queue WHERE retry_id=?", "Retry " + retryId, retryId);
        if (queue.manualRetry(retryId) == 0) throw new ConflictException("Retry " + retryId + " is not retryable in its current state");
        queue.log(null, retryId, null, "MANUAL_RETRY", "requested", AuditService.currentActor());
        audit.record("RETRY_MANUAL", "retry", String.valueOf(retryId), null, null);
        return get(retryId);
    }

    @PostMapping("/retries/{retryId}/cancel")
    public Map<String, Object> cancel(@PathVariable long retryId) {
        rm.one("SELECT 1 FROM finedge_retry_queue WHERE retry_id=?", "Retry " + retryId, retryId);
        if (queue.cancel(retryId) == 0) throw new ConflictException("Only PENDING or EXHAUSTED retries can be cancelled");
        queue.log(null, retryId, null, "CANCELLED", "by operator", AuditService.currentActor());
        audit.record("RETRY_CANCEL", "retry", String.valueOf(retryId), null, null);
        return get(retryId);
    }

    @GetMapping("/recovery/summary")
    public Map<String, Object> summary() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("by_status", rm.list("SELECT status, count(*) AS count FROM finedge_retry_queue GROUP BY status ORDER BY status"));
        m.put("pending_due", rm.list("SELECT count(*) AS count FROM finedge_retry_queue WHERE status='PENDING' AND next_retry_at <= now()").get(0).get("count"));
        m.put("exhausted_last_7d", rm.list("SELECT job_id, retry_id, failure_category, last_error, completed_at FROM finedge_retry_queue WHERE status='EXHAUSTED' AND completed_at > now() - interval '7 days' ORDER BY completed_at DESC"));
        m.put("abandoned_runs_last_7d", rm.list("SELECT count(*) AS count FROM finedge_ingestion_run WHERE status='ABANDONED' AND ended_at > now() - interval '7 days'").get(0).get("count"));
        m.put("recoveries_succeeded_last_7d", rm.list("SELECT count(*) AS count FROM finedge_retry_queue WHERE status='SUCCEEDED' AND completed_at > now() - interval '7 days'").get(0).get("count"));
        return m;
    }

    public record PolicyRequest(Integer apiMaxAttempts, Integer apiInitialDelaySeconds, Double apiBackoffMultiplier, Integer apiMaxDelaySeconds, Integer stepRetryLimit,
                                Integer recoveryMaxAttempts, String recoveryDelaysMinutes) {}

    @PutMapping("/retry-policies/{policyId}")
    public Map<String, Object> updatePolicy(@PathVariable String policyId, @RequestBody PolicyRequest r) {
        Map<String, Object> old = rm.one("SELECT * FROM finedge_retry_policy WHERE policy_id=?", "Policy " + policyId, policyId);
        if (r.recoveryDelaysMinutes() != null && !r.recoveryDelaysMinutes().matches("\\d+(,\\d+)*")) throw new IllegalArgumentException("recoveryDelaysMinutes must be a comma separated list of minutes");
        rm.jdbc().update("""
                UPDATE finedge_retry_policy SET api_max_attempts=COALESCE(?,api_max_attempts), api_initial_delay_seconds=COALESCE(?,api_initial_delay_seconds),
                  api_backoff_multiplier=COALESCE(?,api_backoff_multiplier), api_max_delay_seconds=COALESCE(?,api_max_delay_seconds), step_retry_limit=COALESCE(?,step_retry_limit),
                  recovery_max_attempts=COALESCE(?,recovery_max_attempts), recovery_delays_minutes=COALESCE(?,recovery_delays_minutes), customized=TRUE, updated_at=now() WHERE policy_id=?""",
                r.apiMaxAttempts(), r.apiInitialDelaySeconds(), r.apiBackoffMultiplier(), r.apiMaxDelaySeconds(), r.stepRetryLimit(), r.recoveryMaxAttempts(), r.recoveryDelaysMinutes(), policyId);
        Map<String, Object> now = rm.one("SELECT * FROM finedge_retry_policy WHERE policy_id=?", "Policy", policyId);
        audit.record("RETRY_POLICY_UPDATE", "retry_policy", policyId, old, now);
        return now;
    }
}
