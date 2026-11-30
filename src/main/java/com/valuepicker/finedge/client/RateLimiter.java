package com.valuepicker.finedge.client;

import java.util.concurrent.locks.LockSupport;

/** Token-bucket style limiter shared by ALL workers in this JVM (one instance bean), not per request. */
public class RateLimiter implements Throttle {
    private final long intervalNanos;
    private long nextFreeNanos;
    private final java.util.function.LongSupplier nanoTime;

    public RateLimiter(double permitsPerSecond) { this(permitsPerSecond, System::nanoTime); }
    RateLimiter(double permitsPerSecond, java.util.function.LongSupplier nanoTime) {
        this.intervalNanos = (long) (1_000_000_000d / permitsPerSecond);
        this.nanoTime = nanoTime;
        this.nextFreeNanos = nanoTime.getAsLong();
    }

    /** Blocks until a permit is available; returns the nanos waited. */
    @Override public long acquire() throws InterruptedException {
        long wait;
        synchronized (this) {
            long now = nanoTime.getAsLong();
            long slot = Math.max(now, nextFreeNanos);
            nextFreeNanos = slot + intervalNanos;
            wait = slot - now;
        }
        if (wait > 0) Throttle.waitNanos(wait);
        return Math.max(wait, 0);
    }

    /** Push the whole bucket back, e.g. after a 429 so all workers back off together. */
    @Override public synchronized void penalize(long nanos) {
        nextFreeNanos = Math.max(nextFreeNanos, nanoTime.getAsLong() + nanos);
    }
}
