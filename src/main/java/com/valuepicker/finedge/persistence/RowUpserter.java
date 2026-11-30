package com.valuepicker.finedge.persistence;

import com.valuepicker.finedge.dataset.ColumnDef;
import com.valuepicker.finedge.dataset.Dataset;
import com.valuepicker.finedge.dataset.Row;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.sql.Types;
import java.time.LocalDate;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * The single database writer used by regular ingestion AND reconciliation repair: JDBC-batched, idempotent
 * INSERT .. ON CONFLICT DO UPDATE that only rewrites a row when its content hash changed.
 */
@Component
public class RowUpserter {
    private final JdbcTemplate jdbc;
    private final Map<String, String> sqlCache = new ConcurrentHashMap<>();
    public RowUpserter(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    /** @return number of rows actually inserted or changed (unchanged rows are no-ops). */
    public int upsert(Dataset ds, List<Row> rows, long runId) { return upsert(ds, rows, runId, false); }

    /**
     * @param force when true the row is rewritten even if its stored record_hash already matches (reconciliation repair: the stored hash
     *              may no longer describe the row's columns, e.g. after a manual edit). Regular ingestion uses force=false.
     */
    public int upsert(Dataset ds, List<Row> rows, long runId, boolean force) {
        if (rows.isEmpty()) return 0;
        List<ColumnDef> cols = ds.columns();
        int[][] counts = jdbc.batchUpdate(sqlCache.computeIfAbsent(ds.id() + force, k -> buildSql(ds, force)), rows, rows.size(), (ps, row) -> {
            int i = 1;
            for (ColumnDef c : cols) bind(ps, i++, c, row.values().get(c.column()));
            ps.setString(i++, row.hash());
            ps.setLong(i, runId);
        });
        int changed = 0;
        for (int[] batch : counts) for (int c : batch) changed += c > 0 ? c : (c == java.sql.Statement.SUCCESS_NO_INFO ? 1 : 0);
        return changed;
    }

    static String buildSql(Dataset ds, boolean force) {
        List<ColumnDef> cols = ds.columns();
        String names = cols.stream().map(ColumnDef::column).collect(Collectors.joining(", "));
        String params = cols.stream().map(c -> c.type() == ColumnDef.ColType.JSONB ? "?::jsonb" : "?").collect(Collectors.joining(", "));
        String keys = cols.stream().filter(ColumnDef::key).map(ColumnDef::column).collect(Collectors.joining(", "));
        String sets = cols.stream().filter(c -> !c.key()).map(c -> c.column() + " = EXCLUDED." + c.column()).collect(Collectors.joining(", "));
        String update = (sets.isEmpty() ? "" : sets + ", ") + "record_hash = EXCLUDED.record_hash, batch_run_id = EXCLUDED.batch_run_id, ingested_at = now(), updated_at = now()";
        return "INSERT INTO " + ds.table() + " (" + names + ", record_hash, batch_run_id) VALUES (" + params + ", ?, ?) " +
                "ON CONFLICT (" + keys + ") DO UPDATE SET " + update + (force ? "" : " WHERE " + ds.table() + ".record_hash IS DISTINCT FROM EXCLUDED.record_hash");
    }

    private static void bind(java.sql.PreparedStatement ps, int i, ColumnDef c, Object v) throws java.sql.SQLException {
        if (v == null) {
            ps.setNull(i, switch (c.type()) { case NUMERIC -> Types.NUMERIC; case BIGINT -> Types.BIGINT; case BOOLEAN -> Types.BOOLEAN;
                case DATE -> Types.DATE; case TIMESTAMP -> Types.TIMESTAMP_WITH_TIMEZONE; default -> Types.VARCHAR; });
            return;
        }
        switch (c.type()) {
            case NUMERIC -> ps.setBigDecimal(i, (BigDecimal) v);
            case BIGINT -> ps.setLong(i, (Long) v);
            case BOOLEAN -> ps.setBoolean(i, (Boolean) v);
            case DATE -> ps.setObject(i, (LocalDate) v);
            case TIMESTAMP -> ps.setObject(i, ((java.time.Instant) v).atOffset(java.time.ZoneOffset.UTC));
            default -> ps.setString(i, v.toString());
        }
    }
}
