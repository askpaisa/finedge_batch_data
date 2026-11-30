package com.valuepicker.finedge.integration;

import com.valuepicker.finedge.client.ClusterRateLimiter;
import com.valuepicker.finedge.client.Throttle;
import com.valuepicker.finedge.config.FinedgeProperties;
import com.valuepicker.finedge.persistence.Tx;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class ClusterRateLimiterIT extends AbstractIT {
    @Autowired Tx tx;
    @Autowired org.springframework.transaction.PlatformTransactionManager txManager;
    static final Throttle NOOP = new Throttle() { public long acquire() { return 0; } public void penalize(long n) { } };

    @BeforeEach void freshBucket() { jdbc.update("UPDATE finedge_rate_limiter SET next_slot = clock_timestamp() WHERE limiter_id='finedge-api'"); }

    @Test void defaultBudgetIs150CallsPerMinute_halfOfTheAccountsLimitOf300() {
        var a = new FinedgeProperties().getApi();
        assertThat(a.getRateLimitPerMinute()).isEqualTo(300);
        assertThat(a.getRateLimitPerMinute() * a.getRateLimitHeadroom()).isEqualTo(150.0);
        assertThat(a.isClusterRateLimit()).isTrue();
    }

    @Test void twoPodsAndManyThreadsShareOneBudget_neverExceedingItInAnyWindow() throws Exception {
        // 1200/min = 50 ms spacing. Two separate limiter objects stand in for two pods; they only share the database row.
        Throttle podA = new ClusterRateLimiter(jdbc, tx, "finedge-api", 1200, NOOP);
        Throttle podB = new ClusterRateLimiter(jdbc, tx, "finedge-api", 1200, NOOP);
        List<Long> stamps = Collections.synchronizedList(new ArrayList<>());
        ExecutorService pool = Executors.newFixedThreadPool(8); CyclicBarrier go = new CyclicBarrier(8); List<Future<?>> fs = new ArrayList<>();
        long t0 = System.nanoTime();
        for (int i = 0; i < 8; i++) { Throttle t = i % 2 == 0 ? podA : podB; fs.add(pool.submit(() -> { go.await(); for (int k = 0; k < 6; k++) { t.acquire(); stamps.add(System.nanoTime()); } return null; })); }
        for (var f : fs) f.get(60, TimeUnit.SECONDS);
        pool.shutdown();
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
        List<Long> sorted = new ArrayList<>(stamps); Collections.sort(sorted);
        assertThat(sorted).hasSize(48);
        assertThat(elapsedMs).as("48 calls at 20/s cannot finish in under ~2.3s however many threads/pods").isGreaterThanOrEqualTo(2200);
        // The guarantee that protects the API budget: slots are handed out 50 ms apart, so any window holds at most (its slots + 1) calls, plus the
        // threads that may wake late together after a JVM stall (GC, busy CPU) - bounded by the number of concurrent callers (8 here).
        // Over a minute that is <= 150 + a handful for the real 150/min budget, far below FineEdge's 300.
        long window = 1_000_000_000L;   // 20 slots of 50 ms
        for (int i = 0; i < sorted.size(); i++) {
            int inWindow = 0; for (int j = i; j < sorted.size() && sorted.get(j) - sorted.get(i) < window; j++) inWindow++;
            assertThat(inWindow).as("calls within 1 s starting at call %d", i).isLessThanOrEqualTo(20 + 1 + 8);
        }
    }

    @Test void a429OnOnePodPushesEveryPodBack() throws Exception {
        Throttle podA = new ClusterRateLimiter(jdbc, tx, "finedge-api", 6000, NOOP);
        Throttle podB = new ClusterRateLimiter(jdbc, tx, "finedge-api", 6000, NOOP);
        podA.acquire();
        podA.penalize(700_000_000L);
        long t0 = System.nanoTime(); podB.acquire();
        assertThat((System.nanoTime() - t0) / 1_000_000).isGreaterThanOrEqualTo(600);
    }

    @Test void whenTheDatabaseIsUnreachableItDegradesToThePerPodLimiter_notToNoLimit() {
        AtomicInteger used = new AtomicInteger();
        Throttle fallback = new Throttle() { public long acquire() { used.incrementAndGet(); return 0; } public void penalize(long n) { } };
        var brokenJdbc = new org.springframework.jdbc.core.JdbcTemplate(new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/none", "x", "x"));
        Throttle t = new ClusterRateLimiter(brokenJdbc, tx, "finedge-api", 240, fallback);
        try { t.acquire(); t.acquire(); } catch (InterruptedException e) { throw new AssertionError(e); }
        assertThat(used.get()).isEqualTo(2);
    }

    @Test void acquiringNeverHoldsTheRowLockAcrossACallerTransaction() throws Exception {
        // The reader runs inside a chunk transaction. If the limiter joined it, the row lock would serialise every pod's chunks.
        var template = new org.springframework.transaction.support.TransactionTemplate(txManager);
        Throttle t = new ClusterRateLimiter(jdbc, tx, "finedge-api", 6000, NOOP);
        template.executeWithoutResult(s -> {
            try { t.acquire(); } catch (InterruptedException e) { throw new AssertionError(e); }
            // a second connection can still claim a slot while the outer transaction is open
            Throttle other = new ClusterRateLimiter(jdbc, tx, "finedge-api", 6000, NOOP);
            assertThat(CompletableFuture.supplyAsync(() -> { try { return other.acquire(); } catch (InterruptedException e) { throw new RuntimeException(e); } }).orTimeout(5, TimeUnit.SECONDS).join()).isGreaterThanOrEqualTo(0);
        });
    }

}
