package com.valuepicker.finedge.api;

import com.valuepicker.finedge.audit.AuditService;
import com.valuepicker.finedge.batch.RunService;
import com.valuepicker.finedge.batch.RunService.LaunchRequest;
import com.valuepicker.finedge.dataset.DatasetRegistry;
import com.valuepicker.finedge.exception.FinedgeExceptions.BadRequestException;
import com.valuepicker.finedge.persistence.ConfigRepository;
import com.valuepicker.finedge.reconciliation.ReconciliationService;
import com.valuepicker.finedge.scheduler.ScheduleService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.*;

@RestController
@RequestMapping("/api/v1/finedge/jobs")
@Tag(name = "Jobs")
public class JobController {
    private final ReadModel rm; private final ConfigRepository config; private final RunService runService; private final ScheduleService schedules;
    private final DatasetRegistry registry; private final ReconciliationService reconciliation; private final AuditService audit;

    public JobController(ReadModel rm, ConfigRepository config, RunService runService, ScheduleService schedules, DatasetRegistry registry,
                         ReconciliationService reconciliation, AuditService audit) {
        this.rm = rm; this.config = config; this.runService = runService; this.schedules = schedules; this.registry = registry; this.reconciliation = reconciliation; this.audit = audit;
    }

    @GetMapping
    @Operation(summary = "List jobs with schedule and last execution")
    public Page<Map<String, Object>> list(@RequestParam(required = false) String type, @RequestParam(required = false) String dataset,
                                          @RequestParam(defaultValue = "0") int page, @RequestParam(defaultValue = "50") int size) {
        Page<Map<String, Object>> p = rm.page("""
                SELECT c.job_id, c.dataset_id, c.job_type, c.default_mode, c.enabled, c.priority, s.cron_expression, s.time_zone, s.enabled AS schedule_enabled,
                       s.mode AS schedule_mode, s.misfire_policy,
                       (SELECT r.status FROM finedge_ingestion_run r WHERE r.job_id=c.job_id ORDER BY r.run_id DESC LIMIT 1) AS last_status,
                       (SELECT r.ended_at FROM finedge_ingestion_run r WHERE r.job_id=c.job_id ORDER BY r.run_id DESC LIMIT 1) AS last_ended_at,
                       (SELECT max(r.ended_at) FROM finedge_ingestion_run r WHERE r.job_id=c.job_id AND r.status='COMPLETED') AS last_success_at""",
                "FROM finedge_job_config c LEFT JOIN finedge_job_schedule s ON s.job_id=c.job_id",
                new ReadModel.Q().eq("c.job_type", type == null ? null : type.toUpperCase()).eq("c.dataset_id", dataset == null ? null : dataset.toUpperCase()), "c.job_id", page, size);
        p.items().forEach(m -> m.put("next_fire_time", schedules.nextFireTime((String) m.get("job_id"))));
        return p;
    }

    @GetMapping("/{jobId}")
    public Map<String, Object> get(@PathVariable String jobId) {
        Map<String, Object> job = new LinkedHashMap<>(rm.one("SELECT * FROM finedge_job_config WHERE job_id=?", "Job " + jobId, jobId));
        job.put("schedule", rm.list("SELECT * FROM finedge_job_schedule WHERE job_id=?", jobId).stream().findFirst().orElse(null));
        job.put("next_fire_time", schedules.nextFireTime(jobId));
        job.put("dataset", rm.one("SELECT dataset_id, enabled, watermark_date, last_success_at, lookback_days, window_days, chunk_size, dq_policy, retry_policy_id FROM finedge_dataset_config WHERE dataset_id=?", "Dataset", job.get("dataset_id")));
        job.put("running", rm.list("SELECT run_id, run_key, started_at, heartbeat_at, owner_id FROM finedge_ingestion_run WHERE job_id=? AND status='RUNNING'", jobId).stream().findFirst().orElse(null));
        job.put("last_execution", rm.list("SELECT * FROM finedge_ingestion_run WHERE job_id=? ORDER BY run_id DESC LIMIT 1", jobId).stream().findFirst().orElse(null));
        return job;
    }

    public record ExecuteRequest(String mode, LocalDate fromDate, LocalDate toDate, String repairMode) {}

    @PostMapping("/{jobId}/execute")
    @Operation(summary = "Start a job now. Returns immediately with the execution (run) id.")
    public ResponseEntity<Map<String, Object>> execute(@PathVariable String jobId, @RequestBody(required = false) ExecuteRequest body) {
        Map<String, Object> job = config.job(jobId);
        ExecuteRequest b = body == null ? new ExecuteRequest(null, null, null, null) : body;
        RunService.LaunchResult r;
        if ("RECONCILIATION".equals(job.get("job_type"))) {
            r = reconciliation.execute((String) job.get("dataset_id"), b.fromDate(), b.toDate(), null, b.repairMode(), null);
        } else {
            String mode = b.mode() == null ? (String) job.get("default_mode") : b.mode().toUpperCase(Locale.ROOT);
            if (!Set.of("FULL", "INCREMENTAL").contains(mode)) throw new BadRequestException("mode must be FULL or INCREMENTAL here; use /backfill for BACKFILL");
            Map<String, String> p = new TreeMap<>(); p.put("mode", mode);
            if (b.fromDate() != null) p.put("from", b.fromDate().toString());
            if (b.toDate() != null) p.put("to", b.toDate().toString());
            r = runService.launch(LaunchRequest.of(jobId, "MANUAL", p));
            audit.record("JOB_EXECUTE", "job", jobId, null, p);
        }
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of("executionId", r.runId(), "runKey", r.runKey(), "status", "RUNNING", "jobId", jobId));
    }

    @PostMapping("/{jobId}/pause") public Map<String, Object> pause(@PathVariable String jobId) { config.job(jobId); schedules.setEnabled(jobId, false); return schedules.get(jobId); }
    @PostMapping("/{jobId}/resume") public Map<String, Object> resume(@PathVariable String jobId) { config.job(jobId); schedules.setEnabled(jobId, true); return schedules.get(jobId); }

    public record ScheduleRequest(String cronExpression, String timeZone, Boolean enabled, OffsetDateTime startAt, OffsetDateTime endAt, String mode, String misfirePolicy) {}

    @PutMapping("/{jobId}/schedule")
    public Map<String, Object> schedule(@PathVariable String jobId, @Valid @RequestBody ScheduleRequest r) {
        config.job(jobId);
        return schedules.update(jobId, new ScheduleService.ScheduleUpdate(r.cronExpression(), r.timeZone(), r.enabled(), r.startAt(), r.endAt(), r.mode(), r.misfirePolicy()));
    }

    public record BackfillRequest(@NotNull LocalDate fromDate, @NotNull LocalDate toDate, String mode) {}

    @PostMapping("/{jobId}/backfill")
    @Operation(summary = "Historical load over [fromDate,toDate]; partitioned, restartable, never moves the incremental watermark")
    public ResponseEntity<Map<String, Object>> backfill(@PathVariable String jobId, @Valid @RequestBody BackfillRequest b) {
        Map<String, Object> job = config.job(jobId);
        if (!"INGESTION".equals(job.get("job_type"))) throw new BadRequestException("Backfill applies to ingestion jobs only");
        if (b.mode() != null && !"BACKFILL".equalsIgnoreCase(b.mode())) throw new BadRequestException("mode must be BACKFILL");
        if (!registry.get((String) job.get("dataset_id")).dateRanged()) throw new BadRequestException("Dataset " + job.get("dataset_id") + " is a snapshot endpoint with no date filter; run it with mode FULL instead");
        if (b.fromDate().isAfter(b.toDate())) throw new BadRequestException("fromDate must not be after toDate");
        if (b.toDate().isAfter(runService.today())) throw new BadRequestException("toDate must not be in the future");
        Map<String, String> p = new TreeMap<>(Map.of("mode", "BACKFILL", "from", b.fromDate().toString(), "to", b.toDate().toString()));
        var r = runService.launch(LaunchRequest.of(jobId, "MANUAL", p));
        audit.record("JOB_BACKFILL", "job", jobId, null, p);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of("executionId", r.runId(), "runKey", r.runKey(), "status", "RUNNING", "jobId", jobId));
    }

    @GetMapping("/{jobId}/executions")
    public Page<Map<String, Object>> executions(@PathVariable String jobId, @RequestParam(required = false) String status,
                                                @RequestParam(defaultValue = "0") int page, @RequestParam(defaultValue = "50") int size) {
        config.job(jobId);
        return rm.page("SELECT *", "FROM finedge_ingestion_run", new ReadModel.Q().eq("job_id", jobId).eq("status", status == null ? null : status.toUpperCase()), "run_id DESC", page, size);
    }
}
