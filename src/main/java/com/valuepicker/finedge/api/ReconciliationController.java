package com.valuepicker.finedge.api;

import com.valuepicker.finedge.reconciliation.ReconciliationService;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.util.*;

@RestController
@RequestMapping("/api/v1/finedge/reconciliation")
@Tag(name = "Reconciliation")
public class ReconciliationController {
    private final ReadModel rm; private final ReconciliationService service;
    public ReconciliationController(ReadModel rm, ReconciliationService service) { this.rm = rm; this.service = service; }

    @GetMapping("/config")
    public List<Map<String, Object>> config() {
        return rm.list("""
                SELECT c.*, s.cron_expression, s.time_zone, s.enabled AS schedule_enabled FROM finedge_reconciliation_config c
                LEFT JOIN finedge_job_schedule s ON s.job_id = 'reconcile-' || lower(c.dataset_id) ORDER BY c.dataset_id""");
    }

    /** Body keys (snake_case): enabled, window_days, full_history, repair_mode, auto_repair_max_ratio, high_discrepancy_threshold, detect_extra_records. */
    @PutMapping("/config/{datasetId}")
    public Map<String, Object> updateConfig(@PathVariable String datasetId, @RequestBody Map<String, Object> body) {
        Set<String> allowed = Set.of("enabled", "window_days", "full_history", "repair_mode", "auto_repair_max_ratio", "high_discrepancy_threshold", "detect_extra_records");
        for (String k : body.keySet()) if (!allowed.contains(k)) throw new IllegalArgumentException("Unknown field " + k);
        return service.updateConfig(datasetId.toUpperCase(), body);
    }

    public record ExecuteRequest(@NotBlank String datasetId, LocalDate fromDate, LocalDate toDate, Boolean fullHistory, Integer windowDays, String repairMode) {}

    @PostMapping("/execute")
    public ResponseEntity<Map<String, Object>> execute(@Valid @RequestBody ExecuteRequest r) {
        var res = service.execute(r.datasetId().toUpperCase(), r.fromDate(), r.toDate(), r.fullHistory(), r.repairMode(), r.windowDays());
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of("executionId", res.runId(), "runKey", res.runKey(), "status", "RUNNING"));
    }

    @GetMapping("/runs")
    public Page<Map<String, Object>> runs(@RequestParam(required = false) String dataset, @RequestParam(required = false) String status,
                                          @RequestParam(defaultValue = "0") int page, @RequestParam(defaultValue = "50") int size) {
        return rm.page("SELECT *", "FROM finedge_reconciliation_run", new ReadModel.Q().eq("dataset_id", dataset == null ? null : dataset.toUpperCase())
                .eq("status", status == null ? null : status.toUpperCase()), "recon_run_id DESC", page, size);
    }

    /** Report: totals plus an explicit verdict. A run is only "verified" when every partition was compared. */
    @GetMapping("/runs/{runId}")
    public Map<String, Object> run(@PathVariable long runId) {
        Map<String, Object> r = new LinkedHashMap<>(rm.one("SELECT *, EXTRACT(EPOCH FROM (COALESCE(ended_at, now()) - started_at))::bigint AS duration_seconds FROM finedge_reconciliation_run WHERE recon_run_id=?", "Reconciliation run " + runId, runId));
        boolean complete = "COMPLETED".equals(r.get("status"));
        r.put("verdict", complete ? ((Number) r.get("unresolved")).longValue() == 0 ? "VERIFIED_NO_OUTSTANDING_DISCREPANCIES" : "VERIFIED_WITH_UNRESOLVED_DISCREPANCIES"
                : "NOT_VERIFIED_" + r.get("status"));
        r.put("by_type", rm.list("SELECT difference_type, repair_status, count(*) AS count FROM finedge_reconciliation_discrepancy WHERE recon_run_id=? GROUP BY 1,2 ORDER BY 1,2", runId));
        r.put("unverifiable_partitions", rm.list("SELECT partition_key, reason FROM finedge_reconciliation_result WHERE recon_run_id=? AND status='UNVERIFIABLE' ORDER BY partition_key LIMIT 100", runId));
        return r;
    }

    @GetMapping("/runs/{runId}/discrepancies")
    public Page<Map<String, Object>> discrepancies(@PathVariable long runId, @RequestParam(required = false) String type, @RequestParam(required = false) String repairStatus,
                                                   @RequestParam(required = false) String severity, @RequestParam(defaultValue = "0") int page, @RequestParam(defaultValue = "50") int size) {
        rm.one("SELECT 1 FROM finedge_reconciliation_run WHERE recon_run_id=?", "Reconciliation run " + runId, runId);
        return rm.page("SELECT discrepancy_id, recon_run_id, dataset_id, partition_key, business_key, affected_date, source_hash, db_hash, difference_type, changed_fields, severity, repair_eligible, repair_status, detected_at, resolved_at",
                "FROM finedge_reconciliation_discrepancy", new ReadModel.Q().eq("recon_run_id", runId).eq("difference_type", type == null ? null : type.toUpperCase())
                        .eq("repair_status", repairStatus == null ? null : repairStatus.toUpperCase()).eq("severity", severity == null ? null : severity.toUpperCase()), "discrepancy_id", page, size);
    }

    @PostMapping("/discrepancies/{id}/repair")
    public Map<String, Object> repair(@PathVariable long id) {
        String outcome = service.repair(id);
        return Map.of("discrepancyId", id, "outcome", outcome);
    }

    @GetMapping("/summary")
    public Map<String, Object> summary() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("latest_by_dataset", rm.list("""
                SELECT DISTINCT ON (dataset_id) dataset_id, recon_run_id, status, started_at, ended_at, partitions_total, partitions_verified, partitions_unverifiable,
                       missing, changed, duplicates, extra, repaired, repair_failed, unresolved
                  FROM finedge_reconciliation_run ORDER BY dataset_id, recon_run_id DESC"""));
        m.put("last_completed_at", rm.list("SELECT max(ended_at) AS at FROM finedge_reconciliation_run WHERE status='COMPLETED'").get(0).get("at"));
        m.put("unresolved_by_type", rm.list("SELECT dataset_id, difference_type, count(*) AS count FROM finedge_reconciliation_discrepancy WHERE resolved_at IS NULL GROUP BY 1,2 ORDER BY 1,2"));
        m.put("detected_last_30d", rm.list("SELECT count(*) AS count FROM finedge_reconciliation_discrepancy WHERE detected_at > now() - interval '30 days'").get(0).get("count"));
        m.put("repaired_last_30d", rm.list("SELECT count(*) AS count FROM finedge_reconciliation_discrepancy WHERE repair_status='REPAIRED' AND resolved_at > now() - interval '30 days'").get(0).get("count"));
        return m;
    }
}
