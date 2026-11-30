package com.valuepicker.finedge.client;

import org.junit.jupiter.api.Test;

import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

class RateLimiterTest {
    @Test void anInterruptedWaiterIsCancelled_notLetThroughEarly() throws Exception {
        RateLimiter rl = new RateLimiter(0.5);   // 2 s spacing
        rl.acquire();                            // first call is free, the second must wait ~2 s
        Thread.currentThread().interrupt();
        org.assertj.core.api.Assertions.assertThatThrownBy(rl::acquire).isInstanceOf(InterruptedException.class);
        Thread.interrupted();                    // clear for the rest of the suite
    }

    @Test void limitIsSharedAcrossThreads() throws Exception {
        RateLimiter rl = new RateLimiter(50);   // 20ms spacing
        ExecutorService pool = Executors.newFixedThreadPool(8);
        long t0 = System.nanoTime();
        CountDownLatch done = new CountDownLatch(25);
        for (int i = 0; i < 25; i++) pool.submit(() -> { try { rl.acquire(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); } done.countDown(); });
        assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
        long ms = (System.nanoTime() - t0) / 1_000_000;
        pool.shutdownNow();
        assertThat(ms).isGreaterThanOrEqualTo(24 * 20 - 40);   // 25 permits at 50/s cannot finish faster than ~480ms regardless of thread count
    }

    @Test void penalizeDelaysEveryone() throws Exception {
        RateLimiter rl = new RateLimiter(1000);
        rl.acquire();
        rl.penalize(200_000_000L);
        long t0 = System.nanoTime(); rl.acquire();
        assertThat((System.nanoTime() - t0) / 1_000_000).isGreaterThanOrEqualTo(150);
    }
}
