package com.valuepicker.finedge.monitoring;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/** DB-backed gauges (queue depth, freshness lag, unresolved discrepancies), refreshed every 30s. */
@Component
public class MetricsGauges {
    private final JdbcTemplate jdbc; private final MeterRegistry reg;
    private final Map<String, AtomicLong> values = new ConcurrentHashMap<>();
    public MetricsGauges(JdbcTemplate jdbc, MeterRegistry reg) { this.jdbc = jdbc; this.reg = reg; }

    private void set(String name, String tagKey, String tagVal, long v) {
        values.computeIfAbsent(name + tagVal, k -> {
            AtomicLong a = new AtomicLong();
            Gauge.builder(name, a, AtomicLong::get).tag(tagKey, tagVal).register(reg);
            return a;
        }).set(v);
    }

    @Scheduled(fixedDelayString = "${finedge.metrics.refresh:PT30S}", initialDelayString = "${finedge.recovery.initial-delay:PT20S}")
    public void refresh() {
        try {
            for (var r : jdbc.queryForList("SELECT status, count(*) c FROM finedge_retry_queue WHERE status IN ('PENDING','CLAIMED','EXHAUSTED') GROUP BY status"))
                set("finedge.retry.queue.depth", "status", (String) r.get("status"), ((Number) r.get("c")).longValue());
            for (var r : jdbc.queryForList("SELECT dataset_id, COALESCE(EXTRACT(EPOCH FROM now() - last_success_at), -1)::bigint lag FROM finedge_dataset_config"))
                set("finedge.dataset.freshness.lag.seconds", "dataset", (String) r.get("dataset_id"), ((Number) r.get("lag")).longValue());
            for (var r : jdbc.queryForList("SELECT dataset_id, count(*) c FROM finedge_reconciliation_discrepancy WHERE resolved_at IS NULL GROUP BY dataset_id"))
                set("finedge.reconciliation.unresolved", "dataset", (String) r.get("dataset_id"), ((Number) r.get("c")).longValue());
        } catch (RuntimeException e) { /* DB hiccup: next tick */ }
    }
}
