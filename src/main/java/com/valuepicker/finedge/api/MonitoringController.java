package com.valuepicker.finedge.api;

import com.valuepicker.finedge.monitoring.AlertService;
import com.valuepicker.finedge.scheduler.ScheduleService;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.web.bind.annotation.*;

import java.util.*;

@RestController
@RequestMapping("/api/v1/finedge")
@Tag(name = "Monitoring")
public class MonitoringController {
    private final ReadModel rm; private final ScheduleService schedules; private final AlertService alerts;
    public MonitoringController(ReadModel rm, ScheduleService schedules, AlertService alerts) { this.rm = rm; this.schedules = schedules; this.alerts = alerts; }

    private static final String DATASET_SQL = """
            SELECT d.dataset_id, d.description, d.target_table, d.endpoint_path, d.enabled, d.watermark_date, d.last_success_at, d.stale_after_hours,
                   EXTRACT(EPOCH FROM (now() - d.last_success_at))::bigint AS lag_seconds,
                   (d.last_success_at IS NULL OR d.last_success_at < now() - make_interval(hours => d.stale_after_hours)) AS stale
              FROM finedge_dataset_config d""";

    @GetMapping("/datasets")
    public List<Map<String, Object>> datasets() { return rm.list(DATASET_SQL + " ORDER BY d.dataset_id"); }

    @GetMapping("/datasets/{datasetId}/freshness")
    public Map<String, Object> freshness(@PathVariable String datasetId) {
        Map<String, Object> m = new LinkedHashMap<>(rm.one(DATASET_SQL + " WHERE d.dataset_id=?", "Dataset " + datasetId, datasetId.toUpperCase()));
        m.put("last_run", rm.list("SELECT run_id, status, mode, started_at, ended_at, records_written, records_changed, records_rejected FROM finedge_ingestion_run WHERE dataset_id=? AND job_type='INGESTION' ORDER BY run_id DESC LIMIT 1", datasetId.toUpperCase()).stream().findFirst().orElse(null));
        m.put("last_reconciliation", rm.list("SELECT recon_run_id, status, ended_at, unresolved FROM finedge_reconciliation_run WHERE dataset_id=? ORDER BY recon_run_id DESC LIMIT 1", datasetId.toUpperCase()).stream().findFirst().orElse(null));
        return m;
    }

    @GetMapping("/monitoring/summary")
    public Map<String, Object> summary() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("running", rm.list("SELECT run_id, job_id, mode, started_at, heartbeat_at, owner_id FROM finedge_ingestion_run WHERE status='RUNNING' ORDER BY started_at"));
        m.put("failed_last_24h", rm.list("SELECT run_id, job_id, status, ended_at, error_summary FROM finedge_ingestion_run WHERE status IN ('FAILED','ABANDONED') AND ended_at > now() - interval '24 hours' ORDER BY ended_at DESC"));
        m.put("retries_pending", rm.list("SELECT retry_id, job_id, attempt_count, max_attempts, next_retry_at, failure_category FROM finedge_retry_queue WHERE status IN ('PENDING','CLAIMED') ORDER BY next_retry_at"));
        m.put("retries_exhausted", rm.list("SELECT retry_id, job_id, failure_category, last_error, completed_at FROM finedge_retry_queue WHERE status='EXHAUSTED' ORDER BY completed_at DESC LIMIT 50"));
        m.put("stale_datasets", rm.list("SELECT * FROM (" + DATASET_SQL + ") x WHERE stale AND enabled"));
        m.put("last_reconciliation", rm.list("SELECT dataset_id, recon_run_id, status, ended_at, missing, changed, repaired, unresolved FROM (SELECT DISTINCT ON (dataset_id) * FROM finedge_reconciliation_run ORDER BY dataset_id, recon_run_id DESC) r ORDER BY dataset_id"));
        m.put("unresolved_discrepancies", rm.list("SELECT count(*) AS count FROM finedge_reconciliation_discrepancy WHERE resolved_at IS NULL").get(0).get("count"));
        m.put("open_alerts", alerts.open());
        m.put("next_executions", next());
        return m;
    }

    @GetMapping("/monitoring/failed-jobs")
    public Page<Map<String, Object>> failed(@RequestParam(defaultValue = "0") int page, @RequestParam(defaultValue = "50") int size) {
        return rm.page("SELECT r.run_id, r.job_id, r.dataset_id, r.status, r.mode, r.started_at, r.ended_at, r.error_summary, r.attempt, q.retry_id, q.status AS retry_status, q.next_retry_at, q.attempt_count, q.max_attempts",
                "FROM finedge_ingestion_run r LEFT JOIN finedge_retry_queue q ON q.job_id=r.job_id AND q.run_key=r.run_key",
                new ReadModel.Q().raw("r.status IN ('FAILED','ABANDONED')").raw("r.ended_at > now() - interval '30 days'"), "r.run_id DESC", page, size);
    }

    @GetMapping("/monitoring/next-executions")
    public List<Map<String, Object>> next() {
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map<String, Object> s : rm.list("SELECT job_id, cron_expression, time_zone, mode, enabled FROM finedge_job_schedule ORDER BY job_id")) {
            Map<String, Object> row = new LinkedHashMap<>(s);
            row.put("next_fire_time", (Boolean) s.get("enabled") ? schedules.nextFireTime((String) s.get("job_id")) : null);
            out.add(row);
        }
        out.sort(Comparator.comparing(r -> (Date) r.get("next_fire_time"), Comparator.nullsLast(Comparator.naturalOrder())));
        return out;
    }
}
