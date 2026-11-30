package com.valuepicker.finedge.batch;

import org.springframework.batch.repeat.RepeatContext;
import org.springframework.batch.repeat.RepeatStatus;
import org.springframework.batch.repeat.context.RepeatContextSupport;
import org.springframework.batch.repeat.policy.CompletionPolicySupport;

/**
 * Ends a chunk at chunkSize items OR at the end of a partition, whichever comes first. Without this a chunk spans partitions, and a
 * fetch failure for partition N+1 would roll back already-read (and otherwise committable) partition N, forcing it to be re-fetched.
 */
public class PartitionAwareCompletionPolicy extends CompletionPolicySupport {
    private final int chunkSize; private final PartitionReader reader;
    public PartitionAwareCompletionPolicy(int chunkSize, PartitionReader reader) { this.chunkSize = chunkSize; this.reader = reader; }

    @Override public RepeatContext start(RepeatContext parent) { reader.clearPartitionEnd(); return new RepeatContextSupport(parent); }
    @Override public void update(RepeatContext context) { ((RepeatContextSupport) context).increment(); }
    @Override public boolean isComplete(RepeatContext context, RepeatStatus result) {
        return (result == null || !result.isContinuable()) || isComplete(context);
    }
    @Override public boolean isComplete(RepeatContext context) {
        return reader.partitionEnded() || ((RepeatContextSupport) context).getStartedCount() >= chunkSize;
    }
}
