package com.valuepicker.finedge.batch;

import com.valuepicker.finedge.dataset.Normalizer;
import com.valuepicker.finedge.dataset.RowValidationException;
import com.valuepicker.finedge.exception.FinedgeExceptions.DataQualityException;
import com.valuepicker.finedge.persistence.ErrorRecorder;
import org.springframework.batch.item.ItemProcessor;

/**
 * Normalise, validate, hash. Invalid records follow the dataset policy: QUARANTINE (default: stored in
 * finedge_raw_payload + finedge_data_quality_issue, counted as rejected, run flagged) or FAIL (step fails, nothing silently dropped).
 * Partition-end markers always pass through so checkpoints stay correct.
 */
public class RowProcessor implements ItemProcessor<IngestItem, IngestItem> {
    private final RunContext ctx; private final ErrorRecorder errors;
    public RowProcessor(RunContext ctx, ErrorRecorder errors) { this.ctx = ctx; this.errors = errors; }

    @Override public IngestItem process(IngestItem item) {
        if (item.raw == null) return item;   // empty-partition marker
        try {
            return item.withRow(Normalizer.toRow(ctx.dataset.columns(), item.raw));
        } catch (RowValidationException e) {
            if ("FAIL".equals(ctx.settings.dqPolicy()))
                throw new DataQualityException("Invalid record in " + ctx.dataset.id() + " partition " + item.partition.key() + ": " + e.getMessage());
            ctx.rejected.incrementAndGet();
            errors.qualityIssue(ctx.runId, ctx.dataset.id(), item.partition.key(), null, e.rule(), "ERROR", e.getMessage(), item.raw);
            return item.last ? item.asMarker() : null;
        }
    }
}
