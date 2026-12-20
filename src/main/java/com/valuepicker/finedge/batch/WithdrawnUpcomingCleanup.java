package com.valuepicker.finedge.batch;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.valuepicker.finedge.client.FinedgeClient;
import com.valuepicker.finedge.dataset.ColumnDef;
import com.valuepicker.finedge.dataset.Dataset;
import com.valuepicker.finedge.dataset.Normalizer;
import com.valuepicker.finedge.dataset.Partition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.StepContribution;
import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.repeat.RepeatStatus;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * For datasets that look ahead: an upcoming entry that was moved or cancelled would otherwise stay forever. Re-reads the upcoming window and
 * deletes future rows FineEdge no longer lists. A failed call deletes nothing, and so does an empty answer.
 */
public class WithdrawnUpcomingCleanup implements Tasklet {
    private static final Logger log = LoggerFactory.getLogger(WithdrawnUpcomingCleanup.class);
    private final RunContext ctx; private final FinedgeClient client; private final JdbcTemplate jdbc;

    public WithdrawnUpcomingCleanup(RunContext ctx, FinedgeClient client, JdbcTemplate jdbc) { this.ctx = ctx; this.client = client; this.jdbc = jdbc; }

    @Override public RepeatStatus execute(StepContribution contribution, ChunkContext chunkContext) {
        Dataset ds = ctx.dataset;
        LocalDate first = ctx.to.plusDays(1), last = ctx.to.plusDays(ds.lookaheadDays());
        Dataset.ApiFetcher api = (path, vars, query) -> client.get(FinedgeClient.ApiCall.of(path, vars, query).withContext(ds.id(), ctx.runId),
                ctx.settings.http(), ctx.settings.apiTimeout());
        List<ObjectNode> listed = new ArrayList<>();
        for (Partition p : ds.plan(plan(first, last))) listed.addAll(ds.fetch(api, p));
        if (listed.isEmpty()) return RepeatStatus.FINISHED;

        List<ColumnDef> keys = ds.columns().stream().filter(ColumnDef::key).toList();
        String names = keys.stream().map(ColumnDef::column).collect(Collectors.joining(", "));
        String tuple = "(" + keys.stream().map(k -> "?").collect(Collectors.joining(", ")) + ")";
        List<Object> args = new ArrayList<>(List.of(first, last));
        for (ObjectNode row : listed) {
            var values = Normalizer.toRow(ds.columns(), row).values();
            keys.forEach(k -> args.add(values.get(k.column())));
        }
        int removed = jdbc.update("DELETE FROM " + ds.table() + " WHERE " + ds.dateColumn() + " BETWEEN ? AND ? AND (" + names + ") NOT IN (VALUES "
                + listed.stream().map(r -> tuple).collect(Collectors.joining(", ")) + ")", args.toArray());
        if (removed > 0) log.info("dataset={} run={} removed {} withdrawn upcoming rows", ds.id(), ctx.runId, removed);
        return RepeatStatus.FINISHED;
    }

    private Dataset.PlanContext plan(LocalDate from, LocalDate to) {
        return new Dataset.PlanContext() {
            public LocalDate from() { return from; }
            public LocalDate to() { return to; }
            public int windowDays() { return ctx.settings.windowDays(); }
            public List<String> reference(String table, String column) { return List.of(); }
        };
    }
}
