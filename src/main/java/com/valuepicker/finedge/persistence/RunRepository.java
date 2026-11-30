package com.valuepicker.finedge.persistence;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.valuepicker.finedge.config.FinedgeProperties;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.stereotype.Repository;

import java.sql.PreparedStatement;
import java.sql.Statement;
import java.time.Instant;
import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** finedge_ingestion_run: execution ownership (DB-enforced one RUNNING per job), heartbeat/lease, counters. */
@Repository
public class RunRepository {
    private final JdbcTemplate jdbc; private final ObjectMapper mapper; private final FinedgeProperties props;
    public RunRepository(JdbcTemplate jdbc, ObjectMapper mapper, FinedgeProperties props) { this.jdbc = jdbc; this.mapper = mapper; this.props = props; }

    public String ownerId() { return props.getInstanceId(); }

    /** @return run id, or empty when another RUNNING run holds the job (unique partial index). */
    public Optional<Long> tryStart(String jobId, String datasetId, String jobType, String mode, String runKey, Long parentRunId,
                                   int attempt, String source, Map<String, String> params) {
        String json;
        try { json = mapper.writeValueAsString(params); } catch (JsonProcessingException e) { throw new IllegalStateException(e); }
        try {
            GeneratedKeyHolder kh = new GeneratedKeyHolder();
            Timestamp lease = Timestamp.from(Instant.now().plus(props.getRecovery().getLeaseDuration()));
            jdbc.update(c -> {
                PreparedStatement ps = c.prepareStatement("""
                        INSERT INTO finedge_ingestion_run (job_id, dataset_id, job_type, mode, run_key, parent_run_id, attempt, trigger_source, params,
                                                           status, owner_id, heartbeat_at, lease_expires_at)
                        VALUES (?,?,?,?,?,?,?,?,?::jsonb,'RUNNING',?, now(), ?)""", Statement.RETURN_GENERATED_KEYS);
                ps.setString(1, jobId); ps.setString(2, datasetId); ps.setString(3, jobType); ps.setString(4, mode); ps.setString(5, runKey);
                ps.setObject(6, parentRunId); ps.setInt(7, attempt); ps.setString(8, source); ps.setString(9, json);
                ps.setString(10, ownerId()); ps.setTimestamp(11, lease);
                return ps;
            }, kh);
            return Optional.of(((Number) kh.getKeys().get("run_id")).longValue());
        } catch (DuplicateKeyException e) {
            return Optional.empty();
        }
    }

    public void attachBatchIds(long runId, long instanceId, long executionId) {
        jdbc.update("UPDATE finedge_ingestion_run SET batch_job_instance_id=?, batch_job_execution_id=? WHERE run_id=?", instanceId, executionId, runId);
    }

    /** Extends the lease of every RUNNING run owned by this pod. */
    public int heartbeat() {
        return jdbc.update("UPDATE finedge_ingestion_run SET heartbeat_at=now(), lease_expires_at=? WHERE status='RUNNING' AND owner_id=?",
                Timestamp.from(Instant.now().plus(props.getRecovery().getLeaseDuration())), ownerId());
    }

    public void finish(long runId, String status, long read, long written, long changed, long rejected, String error) {
        jdbc.update("""
                UPDATE finedge_ingestion_run SET status=?, ended_at=now(), records_read=?, records_written=?, records_changed=?, records_rejected=?,
                       error_summary=?, lease_expires_at=NULL WHERE run_id=? AND status='RUNNING'""",
                status, read, written, changed, rejected, error == null ? null : error.substring(0, Math.min(error.length(), 2000)), runId);
    }

    /** Atomically claims an abandoned run (lease expired). Exactly one pod wins. */
    public boolean claimAbandoned(long runId) {
        return jdbc.update("UPDATE finedge_ingestion_run SET status='ABANDONED', ended_at=now(), error_summary='Worker lease expired (pod lost)' " +
                "WHERE run_id=? AND status='RUNNING' AND lease_expires_at < now()", runId) == 1;
    }

    public List<Map<String, Object>> expiredRuns() {
        return jdbc.queryForList("SELECT * FROM finedge_ingestion_run WHERE status='RUNNING' AND lease_expires_at < now() ORDER BY run_id");
    }

    public void requestStop(long runId, String reason) {
        jdbc.update("UPDATE finedge_ingestion_run SET stop_requested=TRUE, stop_reason=? WHERE run_id=?", reason, runId);
    }

    public Optional<Map<String, Object>> find(long runId) {
        return jdbc.queryForList("SELECT * FROM finedge_ingestion_run WHERE run_id=?", runId).stream().findFirst();
    }

    public List<Map<String, Object>> runningOwnedByMe() {
        return jdbc.queryForList("SELECT * FROM finedge_ingestion_run WHERE status='RUNNING' AND owner_id=?", ownerId());
    }
}
