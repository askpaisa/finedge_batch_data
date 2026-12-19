package com.valuepicker.finedge.batch;

import com.valuepicker.finedge.config.FinedgeProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.StepContribution;
import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.repeat.RepeatStatus;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.ZoneId;

/**
 * Last step of the announcement load (finedge.sync.announcements=true): copies new rows into public.stock_corporate_announcement using
 * sql/sync_announcements.sql, which holds the duplicate rules. Runs in the step's transaction under an advisory lock.
 */
@Component
public class AnnouncementSync implements Tasklet {
    private static final Logger log = LoggerFactory.getLogger(AnnouncementSync.class);
    private final JdbcTemplate jdbc; private final FinedgeProperties props; private final String sql;

    public AnnouncementSync(JdbcTemplate jdbc, FinedgeProperties props) throws IOException {
        this.jdbc = jdbc; this.props = props;
        this.sql = new ClassPathResource("sql/sync_announcements.sql").getContentAsString(StandardCharsets.UTF_8);
    }

    public boolean appliesTo(String datasetId) { return props.getSync().isAnnouncements() && "ANNOUNCEMENTS_ALL".equals(datasetId); }

    @Override public RepeatStatus execute(StepContribution contribution, ChunkContext chunkContext) {
        LocalDate today = LocalDate.now(ZoneId.of(props.getDefaultTimezone()));
        LocalDate from = today.minusDays(props.getSync().getLookbackDays());
        jdbc.query("SELECT pg_advisory_xact_lock(hashtext('finedge-announcement-sync'))", rs -> { });
        JdbcTemplate slow = new JdbcTemplate(jdbc.getDataSource()); slow.setQueryTimeout(900);
        int inserted = new NamedParameterJdbcTemplate(slow).update(sql, new MapSqlParameterSource().addValue("fromDate", from).addValue("toDate", today));
        contribution.incrementWriteCount(inserted);
        log.info("Synced {} announcements into stock_corporate_announcement (announced from {})", inserted, from);
        return RepeatStatus.FINISHED;
    }
}
