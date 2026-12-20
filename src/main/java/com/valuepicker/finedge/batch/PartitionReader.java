package com.valuepicker.finedge.batch;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.valuepicker.finedge.client.FinedgeClient;
import com.valuepicker.finedge.client.FinedgeClient.ApiCall;
import com.valuepicker.finedge.dataset.Dataset;
import com.valuepicker.finedge.dataset.Datasets;
import com.valuepicker.finedge.dataset.Partition;
import com.valuepicker.finedge.exception.FinedgeExceptions.NotFoundException;
import com.valuepicker.finedge.persistence.CheckpointRepository;
import com.valuepicker.finedge.persistence.ConfigRepository;
import com.valuepicker.finedge.persistence.ErrorRecorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.item.ExecutionContext;
import org.springframework.batch.item.ItemStreamReader;

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

/**
 * Plans partitions at open(), skips partitions already DONE for this runKey (restart), then fetches one partition at a
 * time. Memory is bounded by one partition's response (a single symbol-year, an index window, or a snapshot).
 */
public class PartitionReader implements ItemStreamReader<IngestItem> {
    private static final Logger log = LoggerFactory.getLogger(PartitionReader.class);
    private final RunContext ctx; private final FinedgeClient client; private final CheckpointRepository checkpoints;
    private final ConfigRepository config; private final ErrorRecorder errors;
    private Iterator<Partition> partitions = Collections.emptyIterator();
    private final Deque<IngestItem> buffer = new ArrayDeque<>();
    private int total, skipped;
    private volatile boolean partitionEnded;

    public PartitionReader(RunContext ctx, FinedgeClient client, CheckpointRepository checkpoints, ConfigRepository config, ErrorRecorder errors) {
        this.ctx = ctx; this.client = client; this.checkpoints = checkpoints; this.config = config; this.errors = errors;
    }

    @Override public void open(ExecutionContext executionContext) {
        Dataset.PlanContext pc = new Dataset.PlanContext() {
            public java.time.LocalDate from() { return ctx.from; }
            public java.time.LocalDate to() { return ctx.advancesWatermark() ? ctx.to.plusDays(ctx.dataset.lookaheadDays()) : ctx.to; }
            public int windowDays() { return ctx.settings.windowDays(); }
            public List<String> reference(String table, String column) { return config.reference(table, column, ctx.settings.symbolAllowlist()); }
        };
        List<Partition> all = ctx.dataset.plan(pc);
        Set<String> done = checkpoints.doneKeys(ctx.dataset.id(), ctx.runKey);
        checkpoints.clearInProgress(ctx.dataset.id(), ctx.runKey);   // partial partitions are re-fetched; UPSERT makes that idempotent
        List<Partition> todo = all.stream().filter(p -> !done.contains(p.key())).toList();
        total = all.size(); skipped = all.size() - todo.size();
        partitions = todo.iterator();
        log.info("dataset={} run={} partitions total={} alreadyDone={} toProcess={}", ctx.dataset.id(), ctx.runId, total, skipped, todo.size());
    }

    @Override public IngestItem read() {
        while (buffer.isEmpty()) {
            if (!partitions.hasNext()) return null;
            Partition p = partitions.next();
            List<ObjectNode> rows = fetch(p);
            if (rows.isEmpty()) buffer.add(new IngestItem(p, null, true));
            for (int i = 0; i < rows.size(); i++) buffer.add(new IngestItem(p, rows.get(i), i == rows.size() - 1));
        }
        IngestItem it = buffer.poll();
        if (it.raw != null) ctx.read.incrementAndGet();
        if (it.last) partitionEnded = true;
        return it;
    }

    boolean partitionEnded() { return partitionEnded; }
    void clearPartitionEnd() { partitionEnded = false; }

    private List<ObjectNode> fetch(Partition p) {
        Dataset.ApiFetcher api = (path, vars, query) ->
                client.get(ApiCall.of(path, vars, query).withContext(ctx.dataset.id(), ctx.runId), ctx.settings.http(), ctx.settings.apiTimeout());
        try {
            return Datasets.applyAllowlist(ctx.dataset, ctx.dataset.fetch(api, p), ctx.settings.symbolAllowlist(), missing ->
                    errors.qualityIssue(ctx.runId, ctx.dataset.id(), p.key(), missing, "ALLOWLISTED_SYMBOL_NOT_IN_SOURCE", "ERROR", "Allowlisted symbol " + missing + " was not returned by FineEdge", null));
        } catch (NotFoundException nf) {
            if (!ctx.dataset.emptyOn404()) throw nf;   // e.g. a snapshot endpoint returning 404 is a real failure
            errors.qualityIssue(ctx.runId, ctx.dataset.id(), p.key(), null, "SOURCE_404", "INFO", "FineEdge returned 404 for partition; treated as no data", null);
            return List.of();
        }
    }
}
