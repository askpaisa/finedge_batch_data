package com.valuepicker.finedge.client;

import com.valuepicker.finedge.persistence.Tx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.concurrent.locks.LockSupport;

/**
 * Cluster-wide leaky bucket in PostgreSQL. Every call atomically claims the next free slot (row-locked UPDATE, DB clock, committed in its own
 * transaction so the lock is never held across a batch chunk) and sleeps until that slot. Slots are at least 60/limit seconds apart, so across ALL
 * pods no 60-second window - including one straddling a minute boundary - can contain more than {@code permitsPerMinute} calls.
 * If the database is unreachable it degrades to a per-pod limiter (the configured fallback rate), never to "no limit".
 */
public class ClusterRateLimiter implements Throttle {
    private static final Logger log = LoggerFactory.getLogger(ClusterRateLimiter.class);
    private final JdbcTemplate jdbc; private final Tx tx; private final String id; private final double spacingSeconds; private final Throttle fallback;
    private volatile long lastWarnNanos;

    public ClusterRateLimiter(JdbcTemplate jdbc, Tx tx, String id, double permitsPerMinute, Throttle fallback) {
        this.jdbc = jdbc; this.tx = tx; this.id = id; this.spacingSeconds = 60.0 / permitsPerMinute; this.fallback = fallback;
    }

    @Override public long acquire() throws InterruptedException {
        double waitSeconds;
        try {
            waitSeconds = tx.requiresNew(() -> jdbc.queryForObject("""
                    UPDATE finedge_rate_limiter
                       SET next_slot = GREATEST(next_slot, clock_timestamp()) + make_interval(secs => ?), updated_at = now()
                     WHERE limiter_id = ?
                    RETURNING EXTRACT(EPOCH FROM (next_slot - make_interval(secs => ?) - clock_timestamp()))::float8""", Double.class, spacingSeconds, id, spacingSeconds));
        } catch (RuntimeException e) {
            warn(e);
            return fallback.acquire();
        }
        long nanos = (long) (Math.max(waitSeconds, 0) * 1_000_000_000L);
        if (nanos > 0) Throttle.waitNanos(nanos);
        return nanos;
    }

    @Override public void penalize(long nanos) {
        fallback.penalize(nanos);
        try {
            tx.requiresNew(() -> jdbc.update("UPDATE finedge_rate_limiter SET next_slot = GREATEST(next_slot, clock_timestamp() + make_interval(secs => ?)), updated_at = now() WHERE limiter_id = ?",
                    nanos / 1e9, id));
        } catch (RuntimeException e) { warn(e); }
    }

    private void warn(RuntimeException e) {
        long now = System.nanoTime();
        if (now - lastWarnNanos > 60_000_000_000L) { lastWarnNanos = now; log.warn("Cluster rate limiter unavailable ({}); using per-pod fallback limiter", e.toString()); }
    }
}
