package com.valuepicker.finedge.scheduler;

import com.valuepicker.finedge.batch.RunService;
import com.valuepicker.finedge.batch.RunService.LaunchRequest;
import com.valuepicker.finedge.exception.FinedgeExceptions.*;
import com.valuepicker.finedge.monitoring.AlertService;
import com.valuepicker.finedge.persistence.ConfigRepository;
import com.valuepicker.finedge.reconciliation.ReconciliationService;
import com.valuepicker.finedge.recovery.RecoveryService;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.TreeMap;

@Service
public class JobTriggerService {
    private static final Logger log = LoggerFactory.getLogger(JobTriggerService.class);
    private final RunService runService; private final JdbcTemplate jdbc; private final ConfigRepository config; private final RecoveryService recovery;
    private final ReconciliationService reconciliation; private final AlertService alerts; private final MeterRegistry meters;

    public JobTriggerService(RunService runService, JdbcTemplate jdbc, ConfigRepository config, RecoveryService recovery, ReconciliationService reconciliation,
                             AlertService alerts, MeterRegistry meters) {
        this.runService = runService; this.jdbc = jdbc; this.config = config; this.recovery = recovery; this.reconciliation = reconciliation; this.alerts = alerts; this.meters = meters;
    }

    /** Never throws: a Quartz job must not blow up the scheduler thread. */
    public void fireScheduled(String jobId) {
        Map<String, Object> job = config.job(jobId);
        String datasetId = (String) job.get("dataset_id");
        String mode = jdbc.queryForObject("SELECT mode FROM finedge_job_schedule WHERE job_id=?", String.class, jobId);
        Map<String, String> params = new TreeMap<>();
        if ("RECONCILIATION".equals(job.get("job_type"))) {
            if (!Boolean.TRUE.equals(jdbc.queryForObject("SELECT enabled FROM finedge_reconciliation_config WHERE dataset_id=?", Boolean.class, datasetId))) {
                log.info("Reconciliation disabled for {}; skipping scheduled run", datasetId); return;
            }
            params.putAll(reconciliation.defaultParams(datasetId));
            params.put("trigger", "SCHEDULE");
        } else params.put("mode", mode);
        try {
            var r = runService.launch(LaunchRequest.of(jobId, "SCHEDULE", params));
            log.info("Scheduled job {} started as run {}", jobId, r.runId());
        } catch (ConflictException e) {
            log.warn("Scheduled job {} skipped: {}", jobId, e.getMessage());
            meters.counter("finedge.schedule.skipped", "job", jobId).increment();
        } catch (DependencyUnmetException e) {
            recovery.enqueueDependencyWait(jobId, datasetId, params, e.getMessage());
        } catch (ConfigurationException e) {
            alerts.raise(AlertService.Type.AUTHENTICATION_FAILURE, "configuration", "CRITICAL", e.getMessage());
        } catch (RuntimeException e) {
            log.error("Scheduled job {} could not start: {}", jobId, e.toString());
            alerts.raise(AlertService.Type.PERMANENT_JOB_FAILURE, jobId, "ERROR", "Could not start scheduled job: " + e);
        }
    }
}
