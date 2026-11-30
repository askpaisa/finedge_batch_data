package com.valuepicker.finedge.client;

/** Admission control for outgoing FineEdge calls. */
public interface Throttle {
    /** Blocks until the caller may make one call; returns nanoseconds waited. @throws InterruptedException if the waiting thread is interrupted (never silently skipped) */
    long acquire() throws InterruptedException;

    /** Waits for the full duration even if the JVM wakes the thread early; an interrupt aborts the wait. */
    static void waitNanos(long nanos) throws InterruptedException {
        long deadline = System.nanoTime() + nanos, rem;
        while ((rem = deadline - System.nanoTime()) > 0) {
            if (Thread.interrupted()) throw new InterruptedException("interrupted while waiting for the API rate limit");
            java.util.concurrent.locks.LockSupport.parkNanos(rem);   // may return early (spurious wake-up): loop re-checks the deadline
        }
    }
    /** Push every caller back (e.g. after HTTP 429). */
    void penalize(long nanos);
}
