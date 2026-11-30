package com.valuepicker.finedge.batch;

import com.valuepicker.finedge.dataset.Row;
import com.valuepicker.finedge.persistence.CheckpointRepository;
import com.valuepicker.finedge.persistence.RowUpserter;
import org.springframework.batch.item.Chunk;
import org.springframework.batch.item.ItemWriter;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Runs inside the chunk transaction: batch UPSERT and partition checkpoint commit (or roll back) together, so a checkpoint can
 * never get ahead of committed data.
 */
public class UpsertWriter implements ItemWriter<IngestItem> {
    private final RunContext ctx; private final RowUpserter upserter; private final CheckpointRepository checkpoints;
    public UpsertWriter(RunContext ctx, RowUpserter upserter, CheckpointRepository checkpoints) { this.ctx = ctx; this.upserter = upserter; this.checkpoints = checkpoints; }

    @Override public void write(Chunk<? extends IngestItem> chunk) {
        List<Row> rows = new ArrayList<>();
        Map<String, long[]> perPartition = new LinkedHashMap<>();   // key -> [rows, lastFlag]
        for (IngestItem it : chunk) {
            long[] a = perPartition.computeIfAbsent(it.partition.key(), k -> new long[2]);
            if (it.row != null) { rows.add(it.row); a[0]++; }
            if (it.last) a[1] = 1;
        }
        int changed = upserter.upsert(ctx.dataset, rows, ctx.runId);
        for (var e : perPartition.entrySet())
            checkpoints.progress(ctx.dataset.id(), ctx.runKey, e.getKey(), e.getValue()[0], e.getValue()[1] == 1);
        ctx.written.addAndGet(rows.size());
        ctx.changed.addAndGet(changed);
    }
}
