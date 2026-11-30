package com.valuepicker.finedge.integration;

import com.valuepicker.finedge.exception.FinedgeExceptions.BadRequestException;
import com.valuepicker.finedge.scheduler.JobTriggerService;
import com.valuepicker.finedge.scheduler.ScheduleService;
import com.valuepicker.finedge.scheduler.ScheduleService.ScheduleUpdate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.quartz.*;
import org.quartz.impl.StdSchedulerFactory;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.DayOfWeek;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;

class SchedulerIT extends AbstractIT {
    @Autowired ScheduleService schedules;
    @Autowired Scheduler scheduler;
    @Autowired JobTriggerService trigger;

    @AfterEach void cleanQuartz() throws Exception { scheduler.clear(); }

    CronTrigger trigger(String jobId) throws Exception { return (CronTrigger) scheduler.getTrigger(TriggerKey.triggerKey(jobId, "finedge")); }

    @Test void everyDatasetHasItsOwnIndependentScheduleStoredInPostgres() {
        assertThat(count("finedge_job_schedule")).isEqualTo(92);
        assertThat(jdbc.queryForObject("SELECT count(DISTINCT job_id) FROM finedge_job_schedule", Long.class)).isEqualTo(92);
        assertThat(jdbc.queryForList("SELECT DISTINCT time_zone FROM finedge_job_schedule", String.class)).containsExactly("Asia/Kolkata");
    }

    @Test void allCompanyAnnouncementsRunEveryHour() throws Exception {
        schedules.apply("ingest-announcements_all");
        CronTrigger t = trigger("ingest-announcements_all");
        java.util.Date a = t.getFireTimeAfter(new java.util.Date()), b = t.getFireTimeAfter(a);
        assertThat(b.getTime() - a.getTime()).isEqualTo(3_600_000L);
        assertThat(jdbc.queryForObject("SELECT mode FROM finedge_job_schedule WHERE job_id='ingest-announcements_all'", String.class)).isEqualTo("INCREMENTAL");
    }

    @Test void defaultWeeklyReconciliationFiresSundayTwoAmIst() throws Exception {
        schedules.apply("reconcile-stock_symbols");
        CronTrigger t = trigger("reconcile-stock_symbols");
        assertThat(t.getCronExpression()).isEqualTo("0 0 2 ? * SUN");
        ZonedDateTime next = t.getFireTimeAfter(new java.util.Date()).toInstant().atZone(ZoneId.of("Asia/Kolkata"));
        assertThat(next.getDayOfWeek()).isEqualTo(DayOfWeek.SUNDAY);
        assertThat(next.getHour()).isEqualTo(2); assertThat(next.getMinute()).isZero();
    }

    @Test void scheduleChangesApplyImmediatelyWithoutRestart_andArePersistedInQuartzTables() throws Exception {
        schedules.apply("ingest-holidays");
        schedules.update("ingest-holidays", new ScheduleUpdate("0 45 19 * * ?", "UTC", null, null, null, null, "DO_NOTHING"));
        CronTrigger t = trigger("ingest-holidays");
        assertThat(t.getCronExpression()).isEqualTo("0 45 19 * * ?");
        assertThat(t.getTimeZone().getID()).isEqualTo("UTC");
        assertThat(t.getMisfireInstruction()).isEqualTo(CronTrigger.MISFIRE_INSTRUCTION_DO_NOTHING);
        var row = jdbc.queryForMap("SELECT cron_expression, time_zone_id FROM finedge_qrtz_cron_triggers WHERE trigger_name='ingest-holidays'");
        assertThat(row).containsEntry("cron_expression", "0 45 19 * * ?").containsEntry("time_zone_id", "UTC");
        assertThat(jdbc.queryForObject("SELECT cron_expression FROM finedge_job_schedule WHERE job_id='ingest-holidays'", String.class)).isEqualTo("0 45 19 * * ?");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_audit_log WHERE action='SCHEDULE_UPDATE' AND entity_id='ingest-holidays'", Long.class)).isEqualTo(1);
    }

    @Test void pauseRemovesTheTrigger_resumeRestoresIt_andStateSurvivesInTheDatabase() throws Exception {
        schedules.apply("ingest-holidays");
        assertThat(trigger("ingest-holidays")).isNotNull();
        schedules.setEnabled("ingest-holidays", false);
        assertThat(trigger("ingest-holidays")).isNull();
        assertThat(jdbc.queryForObject("SELECT enabled FROM finedge_job_schedule WHERE job_id='ingest-holidays'", Boolean.class)).isFalse();
        assertThat(schedules.nextFireTime("ingest-holidays")).isNull();
        schedules.setEnabled("ingest-holidays", true);
        assertThat(trigger("ingest-holidays")).isNotNull();
        assertThat(schedules.nextFireTime("ingest-holidays")).isNotNull();
    }

    @Test void invalidScheduleDefinitionsAreRejected() {
        assertThatThrownBy(() -> schedules.update("ingest-holidays", new ScheduleUpdate("not a cron", null, null, null, null, null, null))).isInstanceOf(BadRequestException.class);
        assertThatThrownBy(() -> schedules.update("ingest-holidays", new ScheduleUpdate(null, "Mars/Phobos", null, null, null, null, null))).isInstanceOf(BadRequestException.class);
        assertThatThrownBy(() -> schedules.update("ingest-holidays", new ScheduleUpdate(null, null, null, null, null, null, "WHENEVER"))).isInstanceOf(BadRequestException.class);
        assertThatThrownBy(() -> schedules.update("ingest-holidays", new ScheduleUpdate(null, null, null, null, null, "RECONCILE", null))).isInstanceOf(BadRequestException.class);
        assertThatThrownBy(() -> schedules.update("ingest-holidays", new ScheduleUpdate(null, null, null, java.time.OffsetDateTime.now().plusDays(2), java.time.OffsetDateTime.now().plusDays(1), null, null))).isInstanceOf(BadRequestException.class);
        assertThat(jdbc.queryForObject("SELECT cron_expression FROM finedge_job_schedule WHERE job_id='ingest-holidays'", String.class)).isEqualTo("0 10 7 ? * MON");
    }

    @Test void scheduleSurvivesRestart_aFreshSchedulerInstanceSeesTheStoredTriggers() throws Exception {
        schedules.apply("ingest-stock_symbols");
        Scheduler restarted = new StdSchedulerFactory(quartzProps("finedge-scheduler", "restarted-node")).getScheduler();   // same name/store as the app's scheduler, new process memory
        try {
            Trigger t = restarted.getTrigger(TriggerKey.triggerKey("ingest-stock_symbols", "finedge"));
            assertThat(t).isNotNull();
            assertThat(((CronTrigger) t).getCronExpression()).isEqualTo("0 0 7 * * ?");
        } finally { restarted.shutdown(); }
    }

    @Test void syncIsIdempotent_soSeveralReplicasStartingTogetherDoNotDuplicateOrFail() throws Exception {
        for (int i = 0; i < 3; i++) schedules.apply("ingest-index_master");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_qrtz_triggers WHERE trigger_name='ingest-index_master'", Long.class)).isEqualTo(1);
    }

    @Test void scheduledFiringStartsTheJobInTheScheduleMode() {
        trigger.fireScheduled("ingest-stock_symbols");
        awaitIdle();
        assertThat(jdbc.queryForObject("SELECT trigger_source||':'||mode||':'||status FROM finedge_ingestion_run", String.class)).isEqualTo("SCHEDULE:FULL:COMPLETED");
    }

    @Test void scheduledFiringNeverOverlapsAnAlreadyRunningExecution() {
        ROUTES.put("/api/v1/stock-symbols", r -> json("[{\"symbol\":\"ITC\"}]").setBodyDelay(1200, java.util.concurrent.TimeUnit.MILLISECONDS));
        trigger.fireScheduled("ingest-stock_symbols");
        trigger.fireScheduled("ingest-stock_symbols");     // second trigger while the first is still running: skipped, not queued, not failed
        awaitIdle();
        assertThat(count("finedge_ingestion_run")).isEqualTo(1);
        assertThat(count("finedge_retry_queue")).isZero();
    }

    @Test void scheduledJobWhosePrerequisiteIsMissingWaitsInTheDurableQueue_insteadOfRunning() {
        trigger.fireScheduled("ingest-daily_quotes");
        assertThat(count("finedge_ingestion_run")).isZero();
        assertThat(jdbc.queryForMap("SELECT failure_category, status FROM finedge_retry_queue")).containsEntry("failure_category", "DEPENDENCY").containsEntry("status", "PENDING");
        run("ingest-stock_symbols", "FULL");
        jdbc.update("UPDATE finedge_retry_queue SET next_retry_at = now()");
        recovery.dispatch(); awaitIdle();
        assertThat(jdbc.queryForObject("SELECT status FROM finedge_retry_queue", String.class)).isEqualTo("SUCCEEDED");
        assertThat(count("finedge_ingestion_run")).isEqualTo(2);
    }

    void awaitIdle() { for (int i = 0; i < 300; i++) { if (jdbc.queryForObject("SELECT count(*) FROM finedge_ingestion_run WHERE status='RUNNING'", Long.class) == 0) break; sleep(100); } sleep(200); }

    // ---- real two-node clustered Quartz against the shared JDBC store ----
    public static final Map<Long, AtomicInteger> FIRES = new ConcurrentHashMap<>();
    public static final Map<String, AtomicInteger> BY_NODE = new ConcurrentHashMap<>();
    public static class CountingJob implements Job {
        @Override public void execute(JobExecutionContext c) throws JobExecutionException {
            FIRES.computeIfAbsent(c.getScheduledFireTime().getTime(), k -> new AtomicInteger()).incrementAndGet();
            try { BY_NODE.computeIfAbsent(c.getScheduler().getSchedulerInstanceId(), k -> new AtomicInteger()).incrementAndGet(); } catch (SchedulerException e) { throw new JobExecutionException(e); }
        }
    }

    static Properties quartzProps(String name, String instanceId) {
        Properties p = new Properties();
        p.put("org.quartz.scheduler.instanceName", name); p.put("org.quartz.scheduler.instanceId", instanceId);
        p.put("org.quartz.threadPool.threadCount", "3");
        p.put("org.quartz.jobStore.class", "org.quartz.impl.jdbcjobstore.JobStoreTX");
        p.put("org.quartz.jobStore.driverDelegateClass", "org.quartz.impl.jdbcjobstore.PostgreSQLDelegate");
        p.put("org.quartz.jobStore.tablePrefix", "finedge_qrtz_"); p.put("org.quartz.jobStore.isClustered", "true"); p.put("org.quartz.jobStore.clusterCheckinInterval", "1000");
        p.put("org.quartz.jobStore.dataSource", "ds");
        p.put("org.quartz.dataSource.ds.provider", "hikaricp");
        p.put("org.quartz.dataSource.ds.driver", "org.postgresql.Driver");
        p.put("org.quartz.dataSource.ds.URL", jdbcUrl + (jdbcUrl.contains("?") ? "&" : "?") + "currentSchema=" + SCHEMA);
        p.put("org.quartz.dataSource.ds.user", dbUser); p.put("org.quartz.dataSource.ds.password", dbPassword); p.put("org.quartz.dataSource.ds.maxConnections", "4");
        return p;
    }

    @Test void twoClusteredNodesNeverFireTheSameTriggerTwice() throws Exception {
        FIRES.clear(); BY_NODE.clear();
        Scheduler a = new StdSchedulerFactory(quartzProps("finedge-it-cluster", "node-A")).getScheduler();
        Scheduler b = new StdSchedulerFactory(quartzProps("finedge-it-cluster", "node-B")).getScheduler();
        try {
            a.clear();
            a.scheduleJob(JobBuilder.newJob(CountingJob.class).withIdentity("count", "it").build(),
                    TriggerBuilder.newTrigger().withIdentity("count", "it").withSchedule(CronScheduleBuilder.cronSchedule("* * * * * ?").withMisfireHandlingInstructionDoNothing()).build());
            a.start(); b.start();
            Thread.sleep(7000);
        } finally { a.clear(); a.shutdown(true); b.shutdown(true); }
        assertThat(FIRES.size()).isGreaterThanOrEqualTo(4);
        assertThat(FIRES.values()).allSatisfy(n -> assertThat(n.get()).as("each scheduled fire time executes exactly once cluster-wide").isEqualTo(1));
        System.out.println("cluster fires by node: " + BY_NODE);
    }
}
