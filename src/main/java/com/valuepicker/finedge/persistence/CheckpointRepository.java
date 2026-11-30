package com.valuepicker.finedge.persistence;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.LocalDate;
import java.util.HashSet;
import java.util.Set;

/**
 * Checkpoints. Partition checkpoints are written by the chunk writer INSIDE the chunk transaction, so a partition is
 * marked DONE only if (and when) its rows are committed. The incremental watermark moves only in the finalize step.
 */
@Repository
public class CheckpointRepository {
    private final JdbcTemplate jdbc;
    public CheckpointRepository(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    public Set<String> doneKeys(String datasetId, String runKey) {
        return new HashSet<>(jdbc.queryForList("SELECT partition_key FROM finedge_ingestion_checkpoint WHERE dataset_id=? AND run_key=? AND status='DONE'", String.class, datasetId, runKey));
    }

    public void clearInProgress(String datasetId, String runKey) {
        jdbc.update("DELETE FROM finedge_ingestion_checkpoint WHERE dataset_id=? AND run_key=? AND status='IN_PROGRESS'", datasetId, runKey);
    }

    /** Called inside the writer's transaction. */
    public void progress(String datasetId, String runKey, String partitionKey, long records, boolean done) {
        jdbc.update("""
                INSERT INTO finedge_ingestion_checkpoint (dataset_id, run_key, partition_key, status, records) VALUES (?,?,?,?,?)
                ON CONFLICT (dataset_id, run_key, partition_key) DO UPDATE
                   SET records = finedge_ingestion_checkpoint.records + EXCLUDED.records,
                       status = CASE WHEN finedge_ingestion_checkpoint.status = 'DONE' OR EXCLUDED.status = 'DONE' THEN 'DONE' ELSE 'IN_PROGRESS' END,
                       updated_at = now()""", datasetId, runKey, partitionKey, done ? "DONE" : "IN_PROGRESS", records);
    }

    public void markSuccess(String datasetId, long runId, LocalDate newWatermark) {
        LocalDate prev = jdbc.query("SELECT watermark_date FROM finedge_dataset_config WHERE dataset_id=? FOR UPDATE",
                rs -> rs.next() ? rs.getObject(1, LocalDate.class) : null, datasetId);
        if (newWatermark != null) {
            // never move the watermark backwards
            LocalDate effective = prev != null && prev.isAfter(newWatermark) ? prev : newWatermark;
            jdbc.update("UPDATE finedge_dataset_config SET watermark_date=?, last_success_at=now(), last_success_run_id=?, updated_at=now() WHERE dataset_id=?", effective, runId, datasetId);
            if (!effective.equals(prev))
                jdbc.update("INSERT INTO finedge_checkpoint_history (dataset_id, previous_watermark, new_watermark, run_id) VALUES (?,?,?,?)", datasetId, prev, effective, runId);
        } else {
            jdbc.update("UPDATE finedge_dataset_config SET last_success_at=now(), last_success_run_id=?, updated_at=now() WHERE dataset_id=?", runId, datasetId);
        }
    }
}
