package com.valuepicker.finedge.batch;

import com.valuepicker.finedge.config.FinedgeProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.ThreadPoolExecutor;

/** Separate bounded pools so reconciliation/backfill/recovery cannot starve daily ingestion. A full queue rejects (run marked REJECTED) rather than growing unbounded. */
@Configuration
public class BatchExecutors {
    private ThreadPoolTaskExecutor pool(String name, int size, int queue) {
        ThreadPoolTaskExecutor e = new ThreadPoolTaskExecutor();
        e.setThreadNamePrefix("finedge-" + name + "-"); e.setCorePoolSize(size); e.setMaxPoolSize(size); e.setQueueCapacity(queue);
        e.setRejectedExecutionHandler(new ThreadPoolExecutor.AbortPolicy());
        e.setWaitForTasksToCompleteOnShutdown(false);   // running jobs are stopped cooperatively by ShutdownCoordinator
        e.initialize();
        return e;
    }
    @Bean(name = "ingestionPool") public ThreadPoolTaskExecutor ingestionPool(FinedgeProperties p) { return pool("ingest", p.getBatch().getMaxConcurrentJobs(), p.getBatch().getQueueCapacity()); }
    @Bean(name = "backfillPool") public ThreadPoolTaskExecutor backfillPool(FinedgeProperties p) { return pool("backfill", p.getBatch().getBackfillConcurrency(), p.getBatch().getQueueCapacity()); }
    @Bean(name = "recoveryPool") public ThreadPoolTaskExecutor recoveryPool(FinedgeProperties p) { return pool("recovery", p.getBatch().getRecoveryConcurrency(), p.getBatch().getQueueCapacity()); }
    @Bean(name = "reconciliationPool") public ThreadPoolTaskExecutor reconciliationPool(FinedgeProperties p) { return pool("reconcile", p.getBatch().getReconciliationConcurrency(), p.getBatch().getQueueCapacity()); }
}
