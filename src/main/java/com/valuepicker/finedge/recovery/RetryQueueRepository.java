package com.valuepicker.finedge.recovery;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.valuepicker.finedge.config.FinedgeProperties;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** finedge_retry_queue. Claiming uses FOR UPDATE SKIP LOCKED + a lease, so replicas never claim the same retry and abandoned claims are recovered. */
@Repository
public class RetryQueueRepository {
    private final JdbcTemplate jdbc; private final ObjectMapper mapper; private final FinedgeProperties props;
    public RetryQueueRepository(JdbcTemplate jdbc, ObjectMapper mapper, FinedgeProperties props) { this.jdbc = jdbc; this.mapper = mapper; this.props = props; }

    /** @return retry id, or empty if an active item already exists for (job, runKey). */
    public Optional<Long> enqueue(String jobId, String datasetId, Long runId, Long instId, Long execId, String runKey, Map<String, String> params,
                                  String category, int maxAttempts, String delaysCsv, int firstDelayMinutes, String error) {
        try {
            return Optional.ofNullable(jdbc.queryForObject("""
                    INSERT INTO finedge_retry_queue (job_id, dataset_id, original_run_id, batch_job_instance_id, batch_job_execution_id, run_key, job_parameters,
                        failure_category, max_attempts, delays_minutes, next_retry_at, last_error, error_history)
                    VALUES (?,?,?,?,?,?,?::jsonb,?,?,?, now() + make_interval(mins => ?), ?, jsonb_build_array(jsonb_build_object('at', now(), 'category', ?::text, 'error', ?::text)))
                    RETURNING retry_id""", Long.class, jobId, datasetId, runId, instId, execId, runKey, json(params), category, maxAttempts, delaysCsv,
                    firstDelayMinutes, error, category, error));
        } catch (DuplicateKeyException e) { return Optional.empty(); }
    }

    public List<Map<String, Object>> claimDue(int limit) {
        String owner = props.getInstanceId();
        return jdbc.queryForList("""
                UPDATE finedge_retry_queue SET status='CLAIMED', lock_owner=?, lease_expires_at=?, attempt_count=attempt_count+1, updated_at=now()
                 WHERE retry_id IN (SELECT retry_id FROM finedge_retry_queue
                                     WHERE (status='PENDING' AND next_retry_at <= now()) OR (status='CLAIMED' AND lease_expires_at < now())
                                     ORDER BY next_retry_at LIMIT ? FOR UPDATE SKIP LOCKED)
                RETURNING *""", owner, Timestamp.from(Instant.now().plus(props.getRecovery().getClaimLease())), limit);
    }

    public int extendClaims() {
        return jdbc.update("UPDATE finedge_retry_queue SET lease_expires_at=? WHERE status='CLAIMED' AND lock_owner=?",
                Timestamp.from(Instant.now().plus(props.getRecovery().getClaimLease())), props.getInstanceId());
    }

    public Optional<Map<String, Object>> findClaimed(String jobId, String runKey) {
        return jdbc.queryForList("SELECT * FROM finedge_retry_queue WHERE job_id=? AND run_key=? AND status='CLAIMED'", jobId, runKey).stream().findFirst();
    }

    public void succeed(long retryId) {
        jdbc.update("UPDATE finedge_retry_queue SET status='SUCCEEDED', completed_at=now(), updated_at=now(), lock_owner=NULL, lease_expires_at=NULL WHERE retry_id=?", retryId);
    }

    public void reschedule(long retryId, int delayMinutes, String category, String error) {
        jdbc.update("""
                UPDATE finedge_retry_queue SET status='PENDING', next_retry_at = now() + make_interval(mins => ?), last_error=?, failure_category=?,
                       error_history = error_history || jsonb_build_array(jsonb_build_object('at', now(), 'category', ?::text, 'error', ?::text)),
                       lock_owner=NULL, lease_expires_at=NULL, updated_at=now() WHERE retry_id=?""", delayMinutes, error, category, category, error, retryId);
    }

    /** Return a claim without consuming an attempt (e.g. job still running, dependency not ready). */
    public void release(long retryId, int delayMinutes, String reason) {
        jdbc.update("""
                UPDATE finedge_retry_queue SET status='PENDING', attempt_count=GREATEST(attempt_count-1,0), next_retry_at = now() + make_interval(mins => ?),
                       last_error=?, lock_owner=NULL, lease_expires_at=NULL, updated_at=now() WHERE retry_id=?""", delayMinutes, reason, retryId);
    }

    public void exhaust(long retryId, String category, String error) {
        jdbc.update("""
                UPDATE finedge_retry_queue SET status='EXHAUSTED', completed_at=now(), last_error=?, failure_category=?,
                       error_history = error_history || jsonb_build_array(jsonb_build_object('at', now(), 'category', ?::text, 'error', ?::text)),
                       lock_owner=NULL, lease_expires_at=NULL, updated_at=now() WHERE retry_id=?""", error, category, category, error, retryId);
    }

    public int manualRetry(long retryId) {   // exactly one more automatic attempt, starting now
        return jdbc.update("""
                UPDATE finedge_retry_queue SET status='PENDING', attempt_count=GREATEST(max_attempts-1,0), next_retry_at=now(), completed_at=NULL, updated_at=now()
                 WHERE retry_id=? AND status IN ('EXHAUSTED','CANCELLED','PENDING')""", retryId);
    }

    public void cancelClaimed(long retryId, String reason) {
        jdbc.update("UPDATE finedge_retry_queue SET status='CANCELLED', last_error=?, completed_at=now(), updated_at=now(), lock_owner=NULL, lease_expires_at=NULL WHERE retry_id=?", reason, retryId);
    }

    public int cancel(long retryId) {
        return jdbc.update("UPDATE finedge_retry_queue SET status='CANCELLED', completed_at=now(), updated_at=now(), lock_owner=NULL, lease_expires_at=NULL WHERE retry_id=? AND status IN ('PENDING','EXHAUSTED')", retryId);
    }

    public void log(Long runId, Long retryId, String jobId, String action, String detail, String actor) {
        jdbc.update("INSERT INTO finedge_job_recovery_log (run_id, retry_id, job_id, action, detail, actor) VALUES (?,?,?,?,?,?)", runId, retryId, jobId, action, detail, actor);
    }

    private String json(Object o) { try { return mapper.writeValueAsString(o); } catch (JsonProcessingException e) { throw new IllegalStateException(e); } }
}
