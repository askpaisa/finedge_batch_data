package com.valuepicker.finedge.integration;

import com.valuepicker.finedge.exception.FinedgeExceptions.ConflictException;
import com.valuepicker.finedge.recovery.RetryQueueRepository;
import com.valuepicker.finedge.scheduler.ScheduleService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.quartz.Scheduler;
import org.quartz.TriggerKey;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.TestPropertySource;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.*;

/** The batch server's configuration: FINEDGE_ENABLED_DATASETS=ANNOUNCEMENTS_ALL. Nothing else may run, be scheduled, or be retried. */
@TestPropertySource(properties = "finedge.enabled-datasets=ANNOUNCEMENTS_ALL")
class AnnouncementsOnlyInstanceIT extends AbstractIT {
    @Autowired ScheduleService schedules;
    @Autowired Scheduler scheduler;
    @Autowired RetryQueueRepository queue;

    @AfterEach void clean() throws Exception { scheduler.clear(); }

    @Override protected void installDefaultRoutes() {
        super.installDefaultRoutes();
        ROUTES.put("/api/v1/corp-announcements", r -> json("[{\"stock_symbol\":\"ABC\",\"nse_code\":\"ABC\",\"bse_code\":\"1\",\"category\":\"Cat\",\"description\":\"d\",\"announcement_date\":\""
                + r.getRequestUrl().queryParameter("from_date") + " 10:00:00\",\"timestamp_unix\":" + java.time.LocalDate.parse(r.getRequestUrl().queryParameter("from_date")).toEpochDay() * 86400 + ",\"pdf_file_link\":\"l\",\"pdf_file_link_hist\":\"\"}]"));
    }

    @Test void onlyCorporateAnnouncementsRun() {
        assertThat(awaitRun(launch("ingest-announcements_all", "BACKFILL", Map.of("from", "2026-11-01", "to", "2026-11-21")))).isEqualTo("COMPLETED");
        assertThat(hits("/api/v1/corp-announcements")).isEqualTo(3);                     // 21 days = three 7-day windows
        assertThat(count("finedge_company_announcement")).isEqualTo(3);
        for (String other : List.of("ingest-stock_symbols", "ingest-holidays", "ingest-daily_quotes", "ingest-announcements", "reconcile-daily_quotes"))
            assertThatThrownBy(() -> launch(other, "FULL")).as(other).isInstanceOf(ConflictException.class).hasMessageContaining("not enabled on this instance");
        assertThat(count("finedge_ingestion_run")).isEqualTo(1);
    }

    @Test void onlyTheAnnouncementJobsAreScheduled() throws Exception {
        for (String job : jdbc.queryForList("SELECT job_id FROM finedge_job_schedule", String.class)) schedules.apply(job);
        List<String> scheduled = jdbc.queryForList("SELECT trigger_name FROM finedge_qrtz_triggers WHERE trigger_group = 'finedge' ORDER BY 1", String.class);
        assertThat(scheduled).containsExactly("ingest-announcements_all", "reconcile-announcements_all");
        assertThat(scheduler.getTrigger(TriggerKey.triggerKey("ingest-holidays", "finedge"))).isNull();
    }

    @Test void leftoverRetriesForOtherDatasetsAreCancelledNotRetriedForever() {
        queue.enqueue("ingest-holidays", "HOLIDAYS", null, null, null, "old-key", Map.of("mode", "FULL"), "SOURCE_UNAVAILABLE", 3, "0,0,0", 0, "from before");
        recovery.dispatch();
        assertThat(jdbc.queryForObject("SELECT status FROM finedge_retry_queue", String.class)).isEqualTo("CANCELLED");
        assertThat(count("finedge_ingestion_run")).isZero();
        assertThat(hits("/api/v1/holidays-calendar")).isZero();
    }
}
