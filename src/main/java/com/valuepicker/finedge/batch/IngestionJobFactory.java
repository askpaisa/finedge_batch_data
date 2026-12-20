package com.valuepicker.finedge.batch;

import com.valuepicker.finedge.client.FinedgeClient;
import com.valuepicker.finedge.persistence.*;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.retry.backoff.FixedBackOffPolicy;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Job "finedge-ingest-&lt;dataset&gt;": step 1 = chunk (read partition -> validate -> batch UPSERT + checkpoint in one tx),
 * step 2 = finalize (advance watermark). Step-level retry (layer 2) covers transient DB errors with chunk rollback; there is
 * no record skipping - invalid records follow the dataset's quarantine/fail policy instead.
 */
@Component
public class IngestionJobFactory implements JobFactory {
    private final JobRepository jobRepository; private final PlatformTransactionManager txManager; private final FinedgeClient client;
    private final CheckpointRepository checkpoints; private final ConfigRepository config; private final ErrorRecorder errors;
    private final RowUpserter upserter; private final RunRepository runs;

    private final JdbcTemplate jdbc;
    private final AnnouncementSync announcementSync;
    private final IndexStockSync indexStockSync;

    public IngestionJobFactory(JobRepository jobRepository, PlatformTransactionManager txManager, FinedgeClient client, CheckpointRepository checkpoints,
                               ConfigRepository config, ErrorRecorder errors, RowUpserter upserter, RunRepository runs,
                               AnnouncementSync announcementSync, IndexStockSync indexStockSync, JdbcTemplate jdbc) {
        this.jdbc = jdbc;
        this.announcementSync = announcementSync;
        this.indexStockSync = indexStockSync;
        this.jobRepository = jobRepository; this.txManager = txManager; this.client = client; this.checkpoints = checkpoints;
        this.config = config; this.errors = errors; this.upserter = upserter; this.runs = runs;
    }

    @Override public boolean supports(String jobType) { return "INGESTION".equals(jobType); }

    @Override public Job build(LaunchContext lc) {
        RunContext ctx = new RunContext(lc.runId(), lc.runKey(), lc.mode(), lc.dataset(), lc.settings(), lc.from(), lc.to());
        RunContextRegistry.register(ctx);
        FixedBackOffPolicy backoff = new FixedBackOffPolicy(); backoff.setBackOffPeriod(2_000);
        PartitionReader reader = new PartitionReader(ctx, client, checkpoints, config, errors);
        Step ingest = new StepBuilder("ingest", jobRepository)
                .<IngestItem, IngestItem>chunk(new PartitionAwareCompletionPolicy(lc.settings().chunkSize(), reader), txManager)
                .reader(reader)
                .processor(new RowProcessor(ctx, errors))
                .writer(new UpsertWriter(ctx, upserter, checkpoints))
                .faultTolerant()
                .retryLimit(lc.settings().stepRetryLimit())
                .retry(TransientDataAccessException.class)
                .retry(DataAccessResourceFailureException.class)
                .noRetry(DuplicateKeyException.class)
                .backOffPolicy(backoff)
                .build();
        Step finalizeStep = new StepBuilder("finalize", jobRepository).tasklet(new FinalizeTasklet(ctx, checkpoints), txManager).build();
        var job = new JobBuilder("finedge-ingest-" + lc.dataset().id().toLowerCase(), jobRepository)
                .listener(new RunLifecycleListener(lc.runId(), runs))
                .start(ingest).next(finalizeStep);
        if (ctx.advancesWatermark() && lc.dataset().lookaheadDays() > 0)
            job = job.next(new StepBuilder("remove-withdrawn-upcoming", jobRepository).tasklet(new WithdrawnUpcomingCleanup(ctx, client, jdbc), txManager).build());
        if (announcementSync.appliesTo(lc.dataset().id()))   // runs only after the load completed; a failure here is retried like any other step
            job = job.next(new StepBuilder("sync-to-stock-announcement", jobRepository).tasklet(announcementSync, txManager).build());
        if (indexStockSync.appliesTo(lc.dataset().id()))
            job = job.next(new StepBuilder("sync-to-index-stock-mapping", jobRepository).tasklet(indexStockSync, txManager).build());
        return job.build();
    }
}
