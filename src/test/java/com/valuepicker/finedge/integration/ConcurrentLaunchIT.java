package com.valuepicker.finedge.integration;

import org.junit.jupiter.api.Test;

import java.util.*;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Several schedules fire in the same second (e.g. 23:00) and, with replicas, on different pods. Spring Batch creates job instances at SERIALIZABLE
 * isolation by default, which PostgreSQL answers with "could not serialize access" when two creations overlap. Launching must survive that.
 */
class ConcurrentLaunchIT extends AbstractIT {
    static final List<String> JOBS = List.of("ingest-stock_symbols", "ingest-holidays", "ingest-index_master", "ingest-corporate_actions", "ingest-symbol_changes", "ingest-name_changes");

    @Test void jobsLaunchedInTheSameInstantAllStartAndComplete() throws Exception {
        for (int round = 1; round <= 4; round++) {
            ExecutorService pool = Executors.newFixedThreadPool(JOBS.size()); CyclicBarrier go = new CyclicBarrier(JOBS.size());
            List<Future<Long>> ids = new ArrayList<>();
            for (String job : JOBS) ids.add(pool.submit(() -> { go.await(); return launch(job, job.contains("holidays") || job.contains("symbols") || job.contains("master") ? "FULL" : "BACKFILL",
                    job.contains("holidays") || job.contains("stock_symbols") || job.contains("master") ? Map.of() : Map.of("from", "2025-01-01", "to", "2025-02-15")); }));
            List<String> statuses = new ArrayList<>();
            for (Future<Long> f : ids) statuses.add(awaitRun(f.get(30, TimeUnit.SECONDS)));
            pool.shutdown();
            assertThat(statuses).as("round " + round).containsOnly("COMPLETED");
        }
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_ingestion_run WHERE error_summary ILIKE '%serialize%'", Long.class)).isZero();
    }
}
