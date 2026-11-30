package com.valuepicker.finedge.reconciliation;

import com.valuepicker.finedge.audit.AuditService;
import com.valuepicker.finedge.batch.RunFinishedEvent;
import com.valuepicker.finedge.batch.RunService;
import com.valuepicker.finedge.batch.RunService.LaunchRequest;
import com.valuepicker.finedge.batch.RunService.LaunchResult;
import com.valuepicker.finedge.dataset.Datasets;
import com.valuepicker.finedge.exception.FinedgeExceptions.BadRequestException;
import com.valuepicker.finedge.exception.FinedgeExceptions.NotFoundResourceException;
import com.valuepicker.finedge.persistence.ConfigRepository;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.util.*;

@Service
public class ReconciliationService {
    public static final Set<String> REPAIR_MODES = Set.of("REPORT_ONLY", "AUTO_REPAIR_SAFE", "MANUAL_APPROVAL");
    private final JdbcTemplate jdbc; private final RunService runService; private final ConfigRepository config; private final AuditService audit; private final ReconciliationEngine engine;

    public ReconciliationService(JdbcTemplate jdbc, RunService runService, ConfigRepository config, AuditService audit, ReconciliationEngine engine) {
        this.jdbc = jdbc; this.runService = runService; this.config = config; this.audit = audit; this.engine = engine;
    }

    public static String jobIdFor(String datasetId) { return "reconcile-" + datasetId.toLowerCase(); }

    /** Window parameters for the scheduled weekly run (config window, or full history). */
    public Map<String, String> defaultParams(String datasetId) {
        var cfg = engine.loadConfig(datasetId);
        LocalDate to = runService.today();
        LocalDate from = cfg.fullHistory() ? Optional.ofNullable(config.dataset(datasetId).historyStart()).orElse(to.minusYears(1)) : to.minusDays(cfg.windowDays());
        Map<String, String> p = new TreeMap<>();
        p.put("mode", "RECONCILE"); p.put("from", from.toString()); p.put("to", to.toString());
        return p;
    }

    public LaunchResult execute(String datasetId, LocalDate from, LocalDate to, Boolean fullHistory, String repairMode, Integer windowDays) {
        config.dataset(datasetId);   // 404 if unknown
        if (!Datasets.byId(datasetId).reconcilable()) throw new BadRequestException(datasetId + " is a point-in-time feed and cannot be reconciled");
        if (repairMode != null && !REPAIR_MODES.contains(repairMode)) throw new BadRequestException("repairMode must be one of " + REPAIR_MODES);
        Map<String, String> p = defaultParams(datasetId);
        if (Boolean.TRUE.equals(fullHistory)) { p.put("from", Optional.ofNullable(config.dataset(datasetId).historyStart()).orElse(runService.today().minusYears(1)).toString()); }
        else if (windowDays != null) p.put("from", runService.today().minusDays(windowDays).toString());
        if (from != null) p.put("from", from.toString());
        if (to != null) p.put("to", to.toString());
        if (repairMode != null) p.put("repairMode", repairMode);
        p.put("trigger", "MANUAL");
        LaunchResult r = runService.launch(LaunchRequest.of(jobIdFor(datasetId), "MANUAL", p));
        audit.record("RECONCILIATION_EXECUTE", "dataset", datasetId, null, p);
        return r;
    }

    public Map<String, Object> updateConfig(String datasetId, Map<String, Object> body) {
        Map<String, Object> old = jdbc.queryForList("SELECT * FROM finedge_reconciliation_config WHERE dataset_id=?", datasetId).stream().findFirst()
                .orElseThrow(() -> new NotFoundResourceException("Unknown dataset " + datasetId));
        String mode = (String) body.getOrDefault("repair_mode", old.get("repair_mode"));
        if (!REPAIR_MODES.contains(mode)) throw new BadRequestException("repair_mode must be one of " + REPAIR_MODES);
        int window = ((Number) body.getOrDefault("window_days", old.get("window_days"))).intValue();
        if (window < 1 || window > 4000) throw new BadRequestException("window_days must be 1..4000");
        double ratio = ((Number) body.getOrDefault("auto_repair_max_ratio", old.get("auto_repair_max_ratio"))).doubleValue();
        if (ratio <= 0 || ratio > 1) throw new BadRequestException("auto_repair_max_ratio must be in (0,1]");
        jdbc.update("""
                UPDATE finedge_reconciliation_config SET enabled=?, window_days=?, full_history=?, repair_mode=?, auto_repair_max_ratio=?, high_discrepancy_threshold=?,
                       detect_extra_records=?, updated_by=?, updated_at=now() WHERE dataset_id=?""",
                body.getOrDefault("enabled", old.get("enabled")), window, body.getOrDefault("full_history", old.get("full_history")), mode, ratio,
                body.getOrDefault("high_discrepancy_threshold", old.get("high_discrepancy_threshold")), body.getOrDefault("detect_extra_records", old.get("detect_extra_records")),
                AuditService.currentActor(), datasetId);
        Map<String, Object> now = jdbc.queryForMap("SELECT * FROM finedge_reconciliation_config WHERE dataset_id=?", datasetId);
        audit.record("RECONCILIATION_CONFIG_UPDATE", "dataset", datasetId, old, now);
        return now;
    }

    public String repair(long discrepancyId) {
        String outcome = engine.repairOne(discrepancyId, AuditService.currentActor());
        audit.record("DISCREPANCY_REPAIR", "discrepancy", String.valueOf(discrepancyId), null, Map.of("outcome", outcome));
        return outcome;
    }

    /** A reconciliation whose execution failed must never look complete. */
    @EventListener
    public void onRunFinished(RunFinishedEvent e) {
        if (!"RECONCILIATION".equals(e.jobType()) || "COMPLETED".equals(e.status())) return;
        jdbc.update("UPDATE finedge_reconciliation_run SET status='FAILED', ended_at=now(), error_summary=? WHERE dataset_id=? AND run_key=? AND status='RUNNING'",
                e.message() == null ? "Execution " + e.status() + " (" + e.category() + ")" : e.message(), e.datasetId(), e.runKey());
    }
}
