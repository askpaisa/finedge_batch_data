package com.valuepicker.finedge.api;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.valuepicker.finedge.audit.AuditService;
import com.valuepicker.finedge.batch.RunService;
import com.valuepicker.finedge.batch.RunService.LaunchRequest;
import com.valuepicker.finedge.exception.FinedgeExceptions.ConflictException;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.OffsetDateTime;
import java.util.*;

@RestController
@RequestMapping("/api/v1/finedge/executions")
@Tag(name = "Executions")
public class ExecutionController {
    private final ReadModel rm; private final RunService runService; private final AuditService audit; private final ObjectMapper mapper;
    public ExecutionController(ReadModel rm, RunService runService, AuditService audit, ObjectMapper mapper) { this.rm = rm; this.runService = runService; this.audit = audit; this.mapper = mapper; }

    @GetMapping
    public Page<Map<String, Object>> list(@RequestParam(required = false) String jobId, @RequestParam(required = false) String dataset, @RequestParam(required = false) String status,
                                          @RequestParam(required = false) OffsetDateTime from, @RequestParam(required = false) OffsetDateTime to,
                                          @RequestParam(defaultValue = "0") int page, @RequestParam(defaultValue = "50") int size) {
        return rm.page("SELECT *", "FROM finedge_ingestion_run", new ReadModel.Q().eq("job_id", jobId).eq("dataset_id", dataset == null ? null : dataset.toUpperCase())
                .eq("status", status == null ? null : status.toUpperCase()).cond("started_at >= ?", from).cond("started_at <= ?", to), "run_id DESC", page, size);
    }

    @GetMapping("/{executionId}")
    public Map<String, Object> get(@PathVariable long executionId) {
        Map<String, Object> run = new LinkedHashMap<>(rm.one("SELECT * FROM finedge_ingestion_run WHERE run_id=?", "Execution " + executionId, executionId));
        Object batchId = run.get("batch_job_execution_id");
        run.put("steps", batchId == null ? List.of() : rm.list("""
                SELECT step_name, status, read_count, write_count, filter_count, commit_count, rollback_count, read_skip_count, write_skip_count, start_time, end_time, exit_code
                  FROM finedge_batch_step_execution WHERE job_execution_id=? ORDER BY step_execution_id""", batchId));
        run.put("checkpoints", rm.list("SELECT status, count(*) AS partitions, sum(records) AS records FROM finedge_ingestion_checkpoint WHERE dataset_id=? AND run_key=? GROUP BY status", run.get("dataset_id"), run.get("run_key")));
        run.put("errors", rm.list("SELECT phase, error_class, message, occurred_at FROM finedge_ingestion_error WHERE run_id=? ORDER BY error_id DESC LIMIT 20", executionId));
        return run;
    }

    @PostMapping("/{executionId}/stop")
    public ResponseEntity<Map<String, Object>> stop(@PathVariable long executionId) {
        runService.requestStop(executionId, "USER");
        audit.record("EXECUTION_STOP", "execution", String.valueOf(executionId), null, null);
        return ResponseEntity.accepted().body(Map.of("executionId", executionId, "status", "STOP_REQUESTED"));
    }

    /** Restarts the SAME Spring Batch job instance (same identifying parameters), resuming from committed checkpoints. */
    @PostMapping("/{executionId}/restart")
    public ResponseEntity<Map<String, Object>> restart(@PathVariable long executionId) throws Exception {
        Map<String, Object> run = rm.one("SELECT * FROM finedge_ingestion_run WHERE run_id=?", "Execution " + executionId, executionId);
        String st = (String) run.get("status");
        if (!Set.of("FAILED", "STOPPED", "ABANDONED").contains(st)) throw new ConflictException("Only FAILED, STOPPED or ABANDONED executions can be restarted (is " + st + ")");
        Map<String, String> params = mapper.readValue(run.get("params").toString(), new TypeReference<Map<String, String>>() {});
        String jobId = (String) run.get("job_id"), runKey = (String) run.get("run_key");
        rm.jdbc().update("UPDATE finedge_retry_queue SET status='CANCELLED', completed_at=now(), updated_at=now() WHERE job_id=? AND run_key=? AND status='PENDING'", jobId, runKey);
        var r = runService.launch(new LaunchRequest(jobId, runKey, executionId, ((Number) run.get("attempt")).intValue() + 1, "MANUAL", params));
        audit.record("EXECUTION_RESTART", "execution", String.valueOf(executionId), null, Map.of("newExecutionId", r.runId()));
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of("executionId", r.runId(), "restartedFrom", executionId, "runKey", r.runKey(), "status", "RUNNING"));
    }
}
