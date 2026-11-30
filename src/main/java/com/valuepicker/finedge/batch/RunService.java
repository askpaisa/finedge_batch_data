package com.valuepicker.finedge.batch;

import com.valuepicker.finedge.audit.AuditService;
import com.valuepicker.finedge.client.FinedgeClient;
import com.valuepicker.finedge.config.FinedgeProperties;
import com.valuepicker.finedge.dataset.DatasetRegistry;
import com.valuepicker.finedge.exception.FinedgeExceptions.*;
import com.valuepicker.finedge.monitoring.AlertService;
import com.valuepicker.finedge.monitoring.FinedgeMetrics;
import com.valuepicker.finedge.persistence.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.batch.core.*;
import org.springframework.batch.core.repository.JobInstanceAlreadyCompleteException;
import org.springframework.batch.core.explore.JobExplorer;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.task.TaskExecutor;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.RejectedExecutionException;

/**
 * Single entry point for starting any job (scheduled, manual, recovery, backfill, reconciliation).
 * Acquires the DB-level execution lock (one RUNNING run per job), resolves the window, checks dependencies, then hands the
 * Spring Batch launch to a bounded pool and returns the run id immediately.
 */
@Service
public class RunService {
    private static final Logger log = LoggerFactory.getLogger(RunService.class);

    public record LaunchRequest(String jobId, String runKey, Long parentRunId, int attempt, String source, Map<String, String> params) {
        public static LaunchRequest of(String jobId, String source, Map<String, String> params) { return new LaunchRequest(jobId, null, null, 1, source, params); }
    }
    public record LaunchResult(long runId, String runKey) {}

    private final ConfigRepository config; private final RunRepository runs; private final DatasetRegistry registry; private final List<JobFactory> factories;
    private final org.springframework.batch.core.launch.JobLauncher launcher; private final JobExplorer explorer; private final JobRepository jobRepository;
    private final FinedgeProperties props; private final FinedgeClient client; private final ApplicationEventPublisher events;
    private final AuditService audit; private final FinedgeMetrics metrics; private final AlertService alerts;
    private final Map<String, TaskExecutor> pools;

    public RunService(ConfigRepository config, RunRepository runs, DatasetRegistry registry, List<JobFactory> factories, JobLauncher launcher,
                      JobExplorer explorer, JobRepository jobRepository, FinedgeProperties props, FinedgeClient client, ApplicationEventPublisher events,
                      AuditService audit, FinedgeMetrics metrics, AlertService alerts,
                      org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor ingestionPool,
                      @org.springframework.beans.factory.annotation.Qualifier("backfillPool") org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor backfillPool,
                      @org.springframework.beans.factory.annotation.Qualifier("recoveryPool") org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor recoveryPool,
                      @org.springframework.beans.factory.annotation.Qualifier("reconciliationPool") org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor reconciliationPool) {
        this.config = config; this.runs = runs; this.registry = registry; this.factories = factories; this.launcher = launcher; this.explorer = explorer;
        this.jobRepository = jobRepository; this.props = props; this.client = client; this.events = events; this.audit = audit; this.metrics = metrics; this.alerts = alerts;
        this.pools = Map.of("ingestion", ingestionPool, "backfill", backfillPool, "recovery", recoveryPool, "reconciliation", reconciliationPool);
    }

    public LocalDate today() { return LocalDate.now(ZoneId.of(props.getDefaultTimezone())); }

    /** @throws ConflictException already running / pool saturated; DependencyUnmetException; ConfigurationException */
    public LaunchResult launch(LaunchRequest req) {
        Map<String, Object> job = config.job(req.jobId());
        if (!(Boolean) job.get("enabled")) throw new ConflictException("Job " + req.jobId() + " is disabled");
        String datasetId = (String) job.get("dataset_id"), jobType = (String) job.get("job_type");
        if (!props.runsDataset(datasetId)) throw new ConflictException("Dataset " + datasetId + " is not enabled on this instance (FINEDGE_ENABLED_DATASETS=" + String.join(",", props.getEnabledDatasets()) + ")");
        DatasetSettings settings = config.dataset(datasetId);
        if (!settings.enabled()) throw new ConflictException("Dataset " + datasetId + " is disabled");
        if (!client.isConfigured()) throw new ConfigurationException("FINEDGE_API_KEY is not configured; refusing to start " + req.jobId());
        for (String dep : config.prerequisites(datasetId))
            if (!config.hasSucceeded(dep)) throw new DependencyUnmetException("Dataset " + datasetId + " requires " + dep + " to have completed successfully");

        Map<String, String> params = new TreeMap<>(req.params() == null ? Map.of() : req.params());
        String mode = params.getOrDefault("mode", (String) job.get("default_mode")).toUpperCase(Locale.ROOT);
        params.put("mode", mode);
        resolveWindow(registry.get(datasetId).dateRanged(), mode, settings, params);
        String runKey = req.runKey() != null ? req.runKey() : UUID.randomUUID().toString();
        params.put("dataset", datasetId);

        Optional<Long> runId = runs.tryStart(req.jobId(), datasetId, jobType, mode, runKey, req.parentRunId(), req.attempt(), req.source(), params);
        if (runId.isEmpty()) throw new ConflictException("Job " + req.jobId() + " already has a RUNNING execution");

        LaunchContext lc = new LaunchContext(runId.get(), req.jobId(), jobType, runKey, mode, registry.get(datasetId), settings,
                LocalDate.parse(params.get("from")), LocalDate.parse(params.get("to")), Collections.unmodifiableMap(params));
        TaskExecutor pool = pools.get(poolFor(jobType, mode, req.source()));
        try {
            pool.execute(() -> execute(lc, req.source()));
        } catch (RejectedExecutionException e) {
            runs.finish(runId.get(), "REJECTED", 0, 0, 0, 0, "Executor pool saturated");
            throw new ConflictException("Executor pool saturated; try again later");
        }
        return new LaunchResult(runId.get(), runKey);
    }

    static String poolFor(String jobType, String mode, String source) {
        if ("RECONCILIATION".equals(jobType)) return "reconciliation";
        if ("RECOVERY".equals(source)) return "recovery";
        if ("BACKFILL".equals(mode)) return "backfill";
        return "ingestion";
    }

    /**
     * Window rules (params are fixed at launch, so a restart replays exactly the same window):
     * INCREMENTAL = [watermark - lookback, today] (no watermark yet: [today - lookback, today] - history needs an explicit BACKFILL);
     * FULL = [history_start, today] for date-ranged datasets; BACKFILL/RECONCILE/REPAIR = caller supplied.
     */
    void resolveWindow(boolean ranged, String mode, DatasetSettings s, Map<String, String> params) {
        LocalDate today = today();
        if (!ranged) { params.putIfAbsent("from", today.toString()); params.putIfAbsent("to", today.toString()); return; }
        switch (mode) {
            case "INCREMENTAL" -> {
                LocalDate base = s.watermark() != null ? s.watermark() : today;
                params.putIfAbsent("from", base.minusDays(s.lookbackDays()).toString());
                params.putIfAbsent("to", today.toString());
            }
            case "FULL" -> {
                params.putIfAbsent("from", (s.historyStart() != null ? s.historyStart() : today.minusYears(1)).toString());
                params.putIfAbsent("to", today.toString());
            }
            case "BACKFILL", "RECONCILE", "REPAIR" -> {
                if (!params.containsKey("from") || !params.containsKey("to")) throw new BadRequestException(mode + " requires from and to");
            }
            default -> throw new BadRequestException("Unsupported mode " + mode);
        }
        if (LocalDate.parse(params.get("from")).isAfter(LocalDate.parse(params.get("to")))) throw new BadRequestException("from must not be after to");
    }

    /** Runs on a pool thread. */
    private void execute(LaunchContext lc, String source) {
        MDC.put("runId", String.valueOf(lc.runId())); MDC.put("jobId", lc.jobId()); MDC.put("correlationId", "run-" + lc.runId());
        Instant start = Instant.now();
        JobExecution je = null; Throwable launchError = null;
        try {
            JobFactory f = factories.stream().filter(x -> x.supports(lc.jobType())).findFirst().orElseThrow(() -> new IllegalStateException("No JobFactory for " + lc.jobType()));
            Job job = f.build(lc);
            JobParametersBuilder b = new JobParametersBuilder();
            lc.params().forEach((k, v) -> b.addString(k, v, true));
            b.addString("runKey", lc.runKey(), true);
            b.addLong("runId", lc.runId(), false);   // non-identifying: a restart is still the same job instance
            je = launchWithRetry(job, b.toJobParameters());
        } catch (Throwable t) {
            launchError = t;
            log.error("Launch failed for run {}: {}", lc.runId(), t.toString());
        } finally {
            try { complete(lc, je, launchError, start); }
            finally { MDC.clear(); }
        }
    }

    /**
     * Job-instance creation can still lose a race with another launch (another pod, or another thread); that is a transient database condition and the
     * job has not started, so it is safe to try again shortly. Anything else propagates.
     */
    private JobExecution launchWithRetry(Job job, JobParameters params) throws Exception {
        for (int attempt = 1; ; attempt++) {
            try { return launcher.run(job, params); }
            catch (org.springframework.dao.ConcurrencyFailureException e) {
                if (attempt >= 5) throw e;
                log.warn("Job launch lost a concurrency race (attempt {}/5): {}", attempt, e.getClass().getSimpleName());
                try { Thread.sleep(150L * attempt + java.util.concurrent.ThreadLocalRandom.current().nextInt(150)); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); throw e; }
            }
        }
    }

    private void complete(LaunchContext lc, JobExecution je, Throwable launchError, Instant start) {
        Map<String, Object> row = runs.find(lc.runId()).orElseThrow();
        String stopReason = (String) row.get("stop_reason");
        Long instId = je == null ? null : je.getJobInstance().getInstanceId(), exId = je == null ? null : je.getId();
        String status, category = null, message = null; boolean retryable = true;
        if (launchError != null) {
            status = "FAILED"; message = ErrorRecorder.sanitize(launchError.toString());
            Throwable root = rootFinedge(launchError);
            if (root instanceof FinedgeException fe) { category = fe.category(); retryable = fe.isRetryable(); }
            else if (launchError instanceof JobInstanceAlreadyCompleteException) { status = "COMPLETED"; message = "Job instance already completed"; }
            else category = "LAUNCH_ERROR";
        } else if (je.getStatus() == BatchStatus.COMPLETED) {
            status = "COMPLETED";
        } else if (je.getStatus() == BatchStatus.STOPPED) {
            status = "STOPPED"; category = stopReason == null ? "STOPPED" : stopReason;
        } else {
            status = "FAILED"; message = ErrorRecorder.sanitize(je.getExitStatus().getExitDescription());
            category = "UNEXPECTED";
            for (Throwable t : je.getAllFailureExceptions()) {
                Throwable root = rootFinedge(t);
                if (root instanceof FinedgeException fe) { category = fe.category(); retryable = fe.isRetryable(); message = ErrorRecorder.sanitize(fe.getMessage()); break; }
                if (rootCause(t) instanceof TransientDataAccessException) category = "DATABASE";
            }
        }
        RunContextSnapshot snap = RunContextRegistry.take(lc.runId());
        runs.finish(lc.runId(), status, snap.read, snap.written, snap.changed, snap.rejected, message);
        metrics.jobFinished(lc.jobId(), status, java.time.Duration.between(start, Instant.now()));
        metrics.records(lc.dataset().id(), "fetched", snap.read); metrics.records(lc.dataset().id(), "changed", snap.changed); metrics.records(lc.dataset().id(), "rejected", snap.rejected);
        if ("AUTHENTICATION".equals(category)) alerts.raise(AlertService.Type.AUTHENTICATION_FAILURE, "finedge-api", "CRITICAL", "FineEdge rejected credentials");
        if ("INVALID_SOURCE_SCHEMA".equals(category)) alerts.raise(AlertService.Type.INVALID_SOURCE_SCHEMA, lc.dataset().id(), "ERROR", message);
        events.publishEvent(new RunFinishedEvent(lc.runId(), lc.jobId(), lc.dataset().id(), lc.jobType(), lc.runKey(), status, category, retryable, message, lc.params(), instId, exId, stopReason));
    }

    static Throwable rootCause(Throwable t) { Throwable c = t; while (c.getCause() != null && c.getCause() != c) c = c.getCause(); return c; }
    static Throwable rootFinedge(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause() == c ? null : c.getCause()) if (c instanceof FinedgeException) return c;
        return null;
    }

    /** Cooperative stop of a running execution (status STOPPING; the step ends after the current chunk). */
    public void requestStop(long runId, String reason) {
        Map<String, Object> run = runs.find(runId).orElseThrow(() -> new NotFoundResourceException("Unknown run " + runId));
        if (!"RUNNING".equals(run.get("status"))) throw new ConflictException("Run " + runId + " is not running (" + run.get("status") + ")");
        runs.requestStop(runId, reason);
        Number exId = (Number) run.get("batch_job_execution_id");
        if (exId == null) return;
        JobExecution je = explorer.getJobExecution(exId.longValue());
        if (je != null && je.isRunning()) { je.setStatus(BatchStatus.STOPPING); jobRepository.update(je); }
    }
}
