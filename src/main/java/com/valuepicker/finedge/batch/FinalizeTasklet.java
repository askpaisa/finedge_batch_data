package com.valuepicker.finedge.batch;

import com.valuepicker.finedge.persistence.CheckpointRepository;
import org.springframework.batch.core.StepContribution;
import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.repeat.RepeatStatus;

/**
 * Second step: runs only if the chunk step completed (all partitions committed). Advances the incremental watermark for
 * FULL/INCREMENTAL runs only; BACKFILL and reconciliation REPAIR runs record nothing here, so they cannot disturb incremental state.
 */
public class FinalizeTasklet implements Tasklet {
    private final RunContext ctx; private final CheckpointRepository checkpoints;
    public FinalizeTasklet(RunContext ctx, CheckpointRepository checkpoints) { this.ctx = ctx; this.checkpoints = checkpoints; }

    @Override public RepeatStatus execute(StepContribution contribution, ChunkContext chunkContext) {
        if (ctx.advancesWatermark()) {
            checkpoints.markSuccess(ctx.dataset.id(), ctx.runId, ctx.dataset.dateRanged() ? ctx.to : null);
        }
        return RepeatStatus.FINISHED;
    }
}
