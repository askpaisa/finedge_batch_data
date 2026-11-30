package com.valuepicker.finedge.scheduler;

import com.valuepicker.finedge.audit.AuditService;
import com.valuepicker.finedge.config.FinedgeProperties;
import com.valuepicker.finedge.exception.FinedgeExceptions.BadRequestException;
import com.valuepicker.finedge.exception.FinedgeExceptions.NotFoundResourceException;
import org.quartz.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.*;

/**
 * finedge_job_schedule is the source of truth; Quartz (clustered JDBC store, tables finedge_qrtz_*) executes it.
 * Edits take effect immediately without restart and are visible to every replica through the shared store.
 * "Paused" == schedule.enabled=false == trigger removed (the DB row keeps the definition).
 */
@Service
public class ScheduleService {
    private static final Logger log = LoggerFactory.getLogger(ScheduleService.class);
    static final String GROUP = "finedge";
    public static final Set<String> MISFIRE = Set.of("FIRE_ONCE_NOW", "DO_NOTHING", "IGNORE");

    private final Scheduler scheduler; private final JdbcTemplate jdbc; private final AuditService audit; private final FinedgeProperties props;
    public ScheduleService(Scheduler scheduler, JdbcTemplate jdbc, AuditService audit, FinedgeProperties props) { this.scheduler = scheduler; this.jdbc = jdbc; this.audit = audit; this.props = props; }

    public record ScheduleUpdate(String cronExpression, String timeZone, Boolean enabled, OffsetDateTime startAt, OffsetDateTime endAt, String mode, String misfirePolicy) {}

    @EventListener(ApplicationReadyEvent.class)
    public void syncAll() {
        if (!props.isSchedulerEnabled()) { log.warn("Scheduler disabled (finedge.scheduler-enabled=false)"); return; }
        for (String jobId : jdbc.queryForList("SELECT s.job_id FROM finedge_job_schedule s JOIN finedge_job_config c USING (job_id)", String.class)) {
            try { apply(jobId); } catch (Exception e) { log.error("Cannot schedule {}: {}", jobId, e.toString()); }
        }
    }

    public Map<String, Object> get(String jobId) {
        return jdbc.queryForList("SELECT * FROM finedge_job_schedule WHERE job_id=?", jobId).stream().findFirst()
                .orElseThrow(() -> new NotFoundResourceException("No schedule for job " + jobId));
    }

    public Map<String, Object> update(String jobId, ScheduleUpdate u) {
        Map<String, Object> old = get(jobId);
        String cron = u.cronExpression() != null ? u.cronExpression() : (String) old.get("cron_expression");
        if (!CronExpression.isValidExpression(cron)) throw new BadRequestException("Invalid Quartz cron expression: " + cron);
        String tz = u.timeZone() != null ? u.timeZone() : (String) old.get("time_zone");
        try { ZoneId.of(tz); } catch (Exception e) { throw new BadRequestException("Unknown time zone: " + tz); }
        String misfire = u.misfirePolicy() != null ? u.misfirePolicy() : (String) old.get("misfire_policy");
        if (!MISFIRE.contains(misfire)) throw new BadRequestException("misfirePolicy must be one of " + MISFIRE);
        String jobType = jdbc.queryForObject("SELECT job_type FROM finedge_job_config WHERE job_id=?", String.class, jobId);
        String mode = u.mode() != null ? u.mode().toUpperCase(Locale.ROOT) : (String) old.get("mode");
        Set<String> allowed = "RECONCILIATION".equals(jobType) ? Set.of("RECONCILE") : Set.of("FULL", "INCREMENTAL");
        if (!allowed.contains(mode)) throw new BadRequestException("mode for " + jobId + " must be one of " + allowed);
        Timestamp start = u.startAt() != null ? Timestamp.from(u.startAt().toInstant()) : (Timestamp) old.get("start_at");
        Timestamp end = u.endAt() != null ? Timestamp.from(u.endAt().toInstant()) : (Timestamp) old.get("end_at");
        if (start != null && end != null && !start.before(end)) throw new BadRequestException("startAt must be before endAt");
        boolean enabled = u.enabled() != null ? u.enabled() : (Boolean) old.get("enabled");
        jdbc.update("UPDATE finedge_job_schedule SET cron_expression=?, time_zone=?, enabled=?, start_at=?, end_at=?, mode=?, misfire_policy=?, updated_by=?, updated_at=now() WHERE job_id=?",
                cron, tz, enabled, start, end, mode, misfire, AuditService.currentActor(), jobId);
        apply(jobId);
        Map<String, Object> now = get(jobId);
        audit.record("SCHEDULE_UPDATE", "job", jobId, old, now);
        return now;
    }

    public void setEnabled(String jobId, boolean enabled) {
        Map<String, Object> old = get(jobId);
        jdbc.update("UPDATE finedge_job_schedule SET enabled=?, updated_by=?, updated_at=now() WHERE job_id=?", enabled, AuditService.currentActor(), jobId);
        apply(jobId);
        audit.record(enabled ? "JOB_RESUME" : "JOB_PAUSE", "job", jobId, old, get(jobId));
    }

    /** Reconciles the Quartz store with the DB row (idempotent; safe if several replicas do it at once). */
    public void apply(String jobId) {
        try {
            Map<String, Object> s = get(jobId);
            Map<String, Object> job = jdbc.queryForMap("SELECT * FROM finedge_job_config WHERE job_id=?", jobId);
            JobKey jk = JobKey.jobKey(jobId, GROUP); TriggerKey tk = TriggerKey.triggerKey(jobId, GROUP);
            boolean active = (Boolean) s.get("enabled") && (Boolean) job.get("enabled") && props.runsDataset((String) job.get("dataset_id"));
            if (!active) { scheduler.unscheduleJob(tk); return; }
            if (!scheduler.checkExists(jk)) {
                try { scheduler.addJob(JobBuilder.newJob(FinedgeQuartzJob.class).withIdentity(jk).storeDurably().requestRecovery(false).build(), false); }
                catch (ObjectAlreadyExistsException ignore) { /* another replica won */ }
            }
            CronScheduleBuilder csb = CronScheduleBuilder.cronSchedule((String) s.get("cron_expression")).inTimeZone(TimeZone.getTimeZone(ZoneId.of((String) s.get("time_zone"))));
            csb = switch ((String) s.get("misfire_policy")) {
                case "DO_NOTHING" -> csb.withMisfireHandlingInstructionDoNothing();
                case "IGNORE" -> csb.withMisfireHandlingInstructionIgnoreMisfires();
                default -> csb.withMisfireHandlingInstructionFireAndProceed();
            };
            TriggerBuilder<CronTrigger> tb = TriggerBuilder.newTrigger().withIdentity(tk).forJob(jk).withPriority(((Number) job.get("priority")).intValue()).withSchedule(csb);
            if (s.get("start_at") != null) tb.startAt(new Date(((Timestamp) s.get("start_at")).getTime())); else tb.startNow();
            if (s.get("end_at") != null) tb.endAt(new Date(((Timestamp) s.get("end_at")).getTime()));
            CronTrigger trigger = tb.build();
            Trigger existing = scheduler.getTrigger(tk);
            try {
                if (existing == null) scheduler.scheduleJob(trigger);
                else if (differs((CronTrigger) existing, trigger, s)) scheduler.rescheduleJob(tk, trigger);
            } catch (ObjectAlreadyExistsException ignore) { /* concurrent sync */ }
        } catch (SchedulerException e) { throw new IllegalStateException("Quartz error for " + jobId + ": " + e.getMessage(), e); }
    }

    private static boolean differs(CronTrigger a, CronTrigger b, Map<String, Object> schedule) {
        boolean startChanged = schedule.get("start_at") != null && a.getStartTime().getTime() != ((Timestamp) schedule.get("start_at")).getTime();
        return !a.getCronExpression().equals(b.getCronExpression()) || !a.getTimeZone().equals(b.getTimeZone()) || a.getMisfireInstruction() != b.getMisfireInstruction()
                || a.getPriority() != b.getPriority() || !Objects.equals(a.getEndTime(), b.getEndTime()) || startChanged;
    }

    public Date nextFireTime(String jobId) {
        try { Trigger t = scheduler.getTrigger(TriggerKey.triggerKey(jobId, GROUP)); return t == null ? null : t.getNextFireTime(); }
        catch (SchedulerException e) { return null; }
    }
}
