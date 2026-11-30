package com.valuepicker.finedge.recovery;

import com.valuepicker.finedge.batch.RunService;
import com.valuepicker.finedge.persistence.RunRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.Map;

/** Keeps this pod's run leases and retry claims alive; stops runs that exceed max_duration_seconds. */
@Service
public class HeartbeatService {
    private static final Logger log = LoggerFactory.getLogger(HeartbeatService.class);
    private final RunRepository runs; private final RetryQueueRepository queue; private final JdbcTemplate jdbc; private final RunService runService;
    public HeartbeatService(RunRepository runs, RetryQueueRepository queue, JdbcTemplate jdbc, RunService runService) { this.runs = runs; this.queue = queue; this.jdbc = jdbc; this.runService = runService; }

    @Scheduled(fixedDelayString = "${finedge.recovery.heartbeat-interval:PT15S}", initialDelayString = "${finedge.recovery.initial-delay:PT5S}")
    public void beat() {
        try {
            runs.heartbeat();
            queue.extendClaims();
            for (Map<String, Object> r : jdbc.queryForList("""
                    SELECT r.run_id FROM finedge_ingestion_run r JOIN finedge_job_config c ON c.job_id = r.job_id
                     WHERE r.status='RUNNING' AND r.owner_id=? AND NOT r.stop_requested AND r.started_at < now() - make_interval(secs => c.max_duration_seconds)""", runs.ownerId())) {
                long id = ((Number) r.get("run_id")).longValue();
                log.warn("Run {} exceeded max duration; stopping for resumable restart", id);
                runService.requestStop(id, "MAX_DURATION");
            }
        } catch (RuntimeException e) { log.warn("heartbeat failed: {}", e.toString()); }
    }
}
