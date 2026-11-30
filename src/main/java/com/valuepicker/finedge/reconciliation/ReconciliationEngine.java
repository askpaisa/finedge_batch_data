package com.valuepicker.finedge.reconciliation;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.valuepicker.finedge.batch.LaunchContext;
import com.valuepicker.finedge.client.FinedgeClient;
import com.valuepicker.finedge.client.FinedgeClient.ApiCall;
import com.valuepicker.finedge.dataset.*;
import com.valuepicker.finedge.exception.FinedgeExceptions.NotEntitledException;
import com.valuepicker.finedge.exception.FinedgeExceptions.NotFoundException;
import com.valuepicker.finedge.monitoring.AlertService;
import com.valuepicker.finedge.monitoring.FinedgeMetrics;
import com.valuepicker.finedge.persistence.ConfigRepository;
import com.valuepicker.finedge.persistence.RowUpserter;
import com.valuepicker.finedge.persistence.Tx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.sql.Array;
import java.sql.ResultSet;
import java.time.LocalDate;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Compares FineEdge (authoritative) with PostgreSQL per partition, classifies discrepancies, optionally repairs, and persists
 * the partition's result atomically. A partition that cannot be verified is recorded UNVERIFIABLE - never as "matched", and
 * never used to infer deletions. Repairs go through {@link RowUpserter}, the same writer as normal ingestion.
 */
@Component
public class ReconciliationEngine {
    private static final Logger log = LoggerFactory.getLogger(ReconciliationEngine.class);

    public record Config(boolean enabled, int windowDays, boolean fullHistory, String repairMode, double maxRatio, int highThreshold, boolean detectExtra) {}
    record Discrepancy(String partition, String key, LocalDate date, String srcHash, String dbHash, String type, List<String> fields, String severity,
                       boolean eligible, ObjectNode sourceRaw, Row sourceRow) {}

    private final JdbcTemplate jdbc; private final Tx tx; private final FinedgeClient client; private final ConfigRepository config; private final RowUpserter upserter;
    private final AlertService alerts; private final FinedgeMetrics metrics; private final ObjectMapper mapper;

    public ReconciliationEngine(JdbcTemplate jdbc, Tx tx, FinedgeClient client, ConfigRepository config, RowUpserter upserter, AlertService alerts,
                                FinedgeMetrics metrics, ObjectMapper mapper) {
        this.jdbc = jdbc; this.tx = tx; this.client = client; this.config = config; this.upserter = upserter; this.alerts = alerts; this.metrics = metrics; this.mapper = mapper;
    }

    public Config loadConfig(String datasetId) {
        return jdbc.queryForObject("SELECT * FROM finedge_reconciliation_config WHERE dataset_id=?", (rs, i) -> new Config(rs.getBoolean("enabled"), rs.getInt("window_days"),
                rs.getBoolean("full_history"), rs.getString("repair_mode"), rs.getDouble("auto_repair_max_ratio"), rs.getInt("high_discrepancy_threshold"),
                rs.getBoolean("detect_extra_records")), datasetId);
    }

    /** Creates (first attempt) or re-opens (restart) the reconciliation run for this runKey. */
    public long openRun(LaunchContext lc, Config cfg) {
        String mode = lc.params().getOrDefault("repairMode", cfg.repairMode());
        return tx.requiresNew(() -> jdbc.queryForObject("""
                INSERT INTO finedge_reconciliation_run (dataset_id, run_key, status, repair_mode, trigger_source, window_from, window_to, last_run_id)
                VALUES (?,?, 'RUNNING', ?, ?, ?, ?, ?)
                ON CONFLICT (dataset_id, run_key) DO UPDATE SET status='RUNNING', error_summary=NULL, ended_at=NULL, last_run_id=EXCLUDED.last_run_id
                RETURNING recon_run_id""", Long.class, lc.dataset().id(), lc.runKey(), mode, lc.params().getOrDefault("trigger", "SCHEDULE"), lc.from(), lc.to(), lc.runId()));
    }

    public List<Partition> plan(LaunchContext lc) {
        Dataset.PlanContext pc = new Dataset.PlanContext() {
            public LocalDate from() { return lc.from(); } public LocalDate to() { return lc.to(); }
            public int windowDays() { return lc.settings().windowDays(); }
            public List<String> reference(String t, String c) { return config.reference(t, c, lc.settings().symbolAllowlist()); }
        };
        return lc.dataset().plan(pc);
    }

    public Set<String> donePartitions(long reconRunId) {
        return new HashSet<>(jdbc.queryForList("SELECT partition_key FROM finedge_reconciliation_result WHERE recon_run_id=?", String.class, reconRunId));
    }

    public void setTotals(long reconRunId, int total) { tx.requiresNew(() -> jdbc.update("UPDATE finedge_reconciliation_run SET partitions_total=? WHERE recon_run_id=?", total, reconRunId)); }

    // ------------------------------------------------------------------------------------------------------------
    public void reconcilePartition(LaunchContext lc, long reconRunId, Config cfg, String repairMode, Partition p) {
        Dataset ds = lc.dataset();
        List<ObjectNode> srcRaw;
        try {
            Dataset.ApiFetcher api = (path, vars, q) -> client.get(ApiCall.of(path, vars, q).withContext(ds.id(), lc.runId()), lc.settings().http(), lc.settings().apiTimeout());
            srcRaw = Datasets.applyAllowlist(ds, ds.fetch(api, p), lc.settings().symbolAllowlist(), m -> { });
        } catch (NotEntitledException ne) {
            saveResult(reconRunId, p, "UNVERIFIABLE", ne.getMessage(), 0, 0, 0, List.of(), 0, 0);
            return;
        } catch (NotFoundException nf) {
            if (!ds.emptyOn404()) {
                saveResult(reconRunId, p, "UNVERIFIABLE", "FineEdge returned 404; cannot confirm source contents", 0, 0, 0, List.of(), 0, 0);
                return;
            }
            srcRaw = List.of();   // documented "nothing here"; an empty source against a populated scope is still UNVERIFIABLE below
        }
        List<Discrepancy> found = new ArrayList<>();
        Map<String, Row> src = new LinkedHashMap<>(); Map<String, ObjectNode> srcRawByKey = new HashMap<>();
        for (ObjectNode raw : srcRaw) {
            Row r;
            try { r = Normalizer.toRow(ds.columns(), raw); }
            catch (RowValidationException e) { found.add(new Discrepancy(p.key(), "invalid:" + Normalizer.sha256(raw.toString()).substring(0, 12), null, null, null, "INVALID_SOURCE",
                    List.of(), "MEDIUM", false, raw, null)); continue; }
            Row prev = src.putIfAbsent(r.businessKey(), r);
            if (prev != null && !prev.hash().equals(r.hash()))
                found.add(new Discrepancy(p.key(), r.businessKey(), dateOf(ds, r), r.hash(), prev.hash(), "INVALID_SOURCE", List.of(), "MEDIUM", false, raw, null));
            else srcRawByKey.putIfAbsent(r.businessKey(), raw);
        }

        Map<String, Row> db = new LinkedHashMap<>(); Set<String> dbDup = new LinkedHashSet<>();
        readDb(ds, p, lc.settings().dbTimeoutSeconds(), db, dbDup, found);

        // Completeness guard: an empty source against a non-empty scope is indistinguishable from an outage/truncation.
        if (src.isEmpty() && !db.isEmpty() && found.stream().noneMatch(d -> d.type().equals("INVALID_SOURCE"))) {
            saveResult(reconRunId, p, "UNVERIFIABLE", "FineEdge returned no records but the database holds " + db.size() + " in this scope; not treated as deletion", 0, db.size(), 0, List.of(), 0, 0);
            return;
        }

        int matched = 0;
        for (var e : src.entrySet()) {
            Row s = e.getValue(), d = db.get(e.getKey());
            if (d == null) found.add(new Discrepancy(p.key(), e.getKey(), dateOf(ds, s), s.hash(), null, "MISSING_IN_DB", List.of(), "HIGH", true, srcRawByKey.get(e.getKey()), s));
            else if (!d.hash().equals(s.hash()))
                found.add(new Discrepancy(p.key(), e.getKey(), dateOf(ds, s), s.hash(), d.hash(), "VALUE_MISMATCH", Normalizer.changedFields(ds.columns(), s.values(), d.values()), "MEDIUM", true, srcRawByKey.get(e.getKey()), s));
            else matched++;
        }
        for (String k : dbDup) found.add(new Discrepancy(p.key(), k, null, null, null, "DUPLICATE_IN_DB", List.of(), "HIGH", false, null, null));
        if (cfg.detectExtra())
            for (var e : db.entrySet()) if (!src.containsKey(e.getKey()))
                found.add(new Discrepancy(p.key(), e.getKey(), dateOf(ds, e.getValue()), null, e.getValue().hash(), "EXTRA_IN_DB", List.of(), "LOW", false, null, null));

        // ---- repair ----
        Map<Discrepancy, String> status = new IdentityHashMap<>();
        List<Discrepancy> repairable = found.stream().filter(Discrepancy::eligible).toList();
        int repaired = 0, repairFailed = 0;
        List<String[]> repairLog = new ArrayList<>();   // discKey, outcome, detail
        if (!repairable.isEmpty()) {
            switch (repairMode) {
                case "AUTO_REPAIR_SAFE" -> {
                    double ratio = (double) repairable.size() / Math.max(src.size(), 1);
                    if (ratio > cfg.maxRatio()) {
                        repairable.forEach(d -> status.put(d, "SKIPPED"));
                        alerts.raise(AlertService.Type.HIGH_DISCREPANCY_COUNT, ds.id(), "CRITICAL", String.format("%s partition %s: %d of %d records differ (%.0f%% > safety limit %.0f%%); automatic repair skipped",
                                ds.id(), p.key(), repairable.size(), src.size(), ratio * 100, cfg.maxRatio() * 100));
                    } else {
                        List<Row> rows = repairable.stream().map(Discrepancy::sourceRow).toList();
                        boolean written;
                        String err = null;
                        try { tx.requiresNew(() -> upserter.upsert(ds, rows, lc.runId(), true)); written = true; }
                        catch (RuntimeException ex) { written = false; err = ex.toString(); }
                        Map<String, Row> after = written ? rereadByKey(ds, p, repairable) : Map.of();
                        for (Discrepancy d : repairable) {
                            Row a = after.get(d.key());
                            boolean ok = written && a != null && a.hash().equals(d.srcHash());
                            status.put(d, ok ? "REPAIRED" : "FAILED");
                            repairLog.add(new String[]{d.key(), ok ? "SUCCESS" : (written ? "VERIFICATION_FAILED" : "FAILED"), ok ? "upserted and re-verified" : (err != null ? err : "post-repair hash mismatch")});
                            if (ok) repaired++; else repairFailed++;
                        }
                        if (repairFailed > 0) alerts.raise(AlertService.Type.AUTO_REPAIR_FAILURE, ds.id(), "ERROR", repairFailed + " automatic repairs failed in " + p.key());
                    }
                }
                case "MANUAL_APPROVAL" -> repairable.forEach(d -> status.put(d, "PENDING_APPROVAL"));
                default -> { /* REPORT_ONLY */ }
            }
        }
        persist(reconRunId, p, found, status, repairLog, src.size(), db.size(), matched, repaired, repairFailed);
        metrics.repair(ds.id(), "success", repaired); metrics.repair(ds.id(), "failed", repairFailed);
        found.stream().collect(Collectors.groupingBy(Discrepancy::type, Collectors.counting())).forEach((t, n) -> metrics.discrepancy(ds.id(), t, n));
    }

    private void persist(long reconRunId, Partition p, List<Discrepancy> found, Map<Discrepancy, String> status, List<String[]> repairLog,
                         int srcCount, int dbCount, int matched, int repaired, int repairFailed) {
        tx.requiresNew(() -> {
            Map<String, Long> ids = new HashMap<>();
            for (Discrepancy d : found) {
                String st = status.getOrDefault(d, "NONE"); boolean resolved = st.equals("REPAIRED");
                Long id = jdbc.queryForObject("""
                        INSERT INTO finedge_reconciliation_discrepancy (recon_run_id, dataset_id, partition_key, business_key, affected_date, source_hash, db_hash, difference_type,
                            changed_fields, severity, repair_eligible, repair_status, source_record, resolved_at)
                        VALUES (?, (SELECT dataset_id FROM finedge_reconciliation_run WHERE recon_run_id=?), ?,?,?,?,?,?, ?, ?,?,?, ?::jsonb, CASE WHEN ? THEN now() END)
                        RETURNING discrepancy_id""", Long.class, reconRunId, reconRunId, d.partition(), d.key(), d.date(), d.srcHash(), d.dbHash(), d.type(),
                        d.fields().toArray(new String[0]), d.severity(), d.eligible(), st, d.sourceRaw() == null ? null : d.sourceRaw().toString(), resolved);
                ids.put(d.key(), id);
            }
            for (String[] r : repairLog)
                jdbc.update("INSERT INTO finedge_reconciliation_repair (discrepancy_id, recon_run_id, action, outcome, verified, detail, actor) VALUES (?,?,?,?,?,?,?)",
                        ids.get(r[0]), reconRunId, "UPSERT_FROM_SOURCE", r[1], "SUCCESS".equals(r[1]), r[2], "system:auto-repair");
            int missing = (int) found.stream().filter(d -> d.type().equals("MISSING_IN_DB")).count(), changed = (int) found.stream().filter(d -> d.type().equals("VALUE_MISMATCH")).count(),
                dup = (int) found.stream().filter(d -> d.type().equals("DUPLICATE_IN_DB")).count(), extra = (int) found.stream().filter(d -> d.type().equals("EXTRA_IN_DB")).count(),
                invalid = (int) found.stream().filter(d -> d.type().equals("INVALID_SOURCE")).count(),
                unresolved = (int) found.stream().filter(d -> !"REPAIRED".equals(status.get(d))).count();
            saveResult(reconRunId, p, "VERIFIED", null, srcCount, dbCount, matched, List.of(), found.size(), 0);
            jdbc.update("""
                    UPDATE finedge_reconciliation_run SET source_records=source_records+?, db_records=db_records+?, matched=matched+?, missing=missing+?, changed=changed+?,
                        duplicates=duplicates+?, extra=extra+?, invalid_source=invalid_source+?, repaired=repaired+?, repair_failed=repair_failed+?, unresolved=unresolved+?
                     WHERE recon_run_id=?""", srcCount, dbCount, matched, missing, changed, dup, extra, invalid, repaired, repairFailed, unresolved, reconRunId);
        });
    }

    private void saveResult(long reconRunId, Partition p, String status, String reason, int src, int db, int matched, List<String> unused, int discrepancies, int x) {
        Runnable w = () -> {
            jdbc.update("""
                    INSERT INTO finedge_reconciliation_result (recon_run_id, partition_key, status, reason, source_records, db_records, matched, discrepancies)
                    VALUES (?,?,?,?,?,?,?,?) ON CONFLICT (recon_run_id, partition_key) DO NOTHING""", reconRunId, p.key(), status, reason, src, db, matched, discrepancies);
            if (status.equals("UNVERIFIABLE")) jdbc.update("UPDATE finedge_reconciliation_run SET db_records=db_records+? WHERE recon_run_id=?", db, reconRunId);
        };
        if (status.equals("UNVERIFIABLE")) tx.requiresNew(w); else w.run();   // VERIFIED is written inside persist()'s transaction
    }

    // ------------------------------------------------------------------------------------------------------------
    private LocalDate dateOf(Dataset ds, Row r) { return ds.dateColumn() == null ? null : (LocalDate) r.values().get(ds.dateColumn()); }

    private void readDb(Dataset ds, Partition p, int timeoutSec, Map<String, Row> out, Set<String> dups, List<Discrepancy> found) {
        Set<String> colNames = ds.columns().stream().map(ColumnDef::column).collect(Collectors.toSet());
        StringBuilder sql = new StringBuilder("SELECT ").append(ds.columns().stream().map(ColumnDef::column).collect(Collectors.joining(", "))).append(" FROM ").append(ds.table()).append(" WHERE TRUE");
        List<Object> args = new ArrayList<>();
        for (var e : p.scope().entrySet()) {
            if (!colNames.contains(e.getKey())) throw new IllegalStateException("scope column not in dataset: " + e.getKey());
            ColumnDef sc = ds.columns().stream().filter(c -> c.column().equals(e.getKey())).findFirst().orElseThrow();
            sql.append(" AND ").append(e.getKey()).append(" = ?");
            args.add(sc.type() == ColumnDef.ColType.BIGINT ? (Object) Long.valueOf(e.getValue()) : e.getValue());   // bind by the column's type
        }
        if (ds.dateColumn() != null && p.from() != null) { sql.append(" AND ").append(ds.dateColumn()).append(" BETWEEN ? AND ?"); args.add(p.from()); args.add(p.to()); }
        JdbcTemplate t = new JdbcTemplate(jdbc.getDataSource()); t.setQueryTimeout(timeoutSec); t.setFetchSize(2000);
        t.query(sql.toString(), (ResultSet rs) -> {
            Map<String, Object> vals = new LinkedHashMap<>();
            try {
                for (ColumnDef c : ds.columns()) vals.put(c.column(), Normalizer.fromDb(c, rs.getObject(c.column())));
            } catch (RuntimeException ex) {
                found.add(new Discrepancy(p.key(), "invalid-target", null, null, null, "INVALID_TARGET", List.of(), "MEDIUM", false, null, null)); return;
            }
            Row row = new Row(vals, Normalizer.businessKey(ds.columns(), vals), Normalizer.hash(ds.columns(), vals));
            if (out.putIfAbsent(row.businessKey(), row) != null) dups.add(row.businessKey());
        }, args.toArray());
    }

    private Map<String, Row> rereadByKey(Dataset ds, Partition p, List<Discrepancy> ds2) {
        Map<String, Row> all = new LinkedHashMap<>();
        readDb(ds, p, 60, all, new LinkedHashSet<>(), new ArrayList<>());
        return all;
    }

    /** Called after the last partition: closes the run with an honest status. */
    public void finish(LaunchContext lc, long reconRunId, Config cfg) {
        Map<String, Object> r = jdbc.queryForMap("SELECT * FROM finedge_reconciliation_run WHERE recon_run_id=?", reconRunId);
        int total = ((Number) r.get("partitions_total")).intValue();
        int verified = jdbc.queryForObject("SELECT count(*) FROM finedge_reconciliation_result WHERE recon_run_id=? AND status='VERIFIED'", Integer.class, reconRunId);
        int unver = jdbc.queryForObject("SELECT count(*) FROM finedge_reconciliation_result WHERE recon_run_id=? AND status='UNVERIFIABLE'", Integer.class, reconRunId);
        String status = (verified == total && unver == 0) ? "COMPLETED" : "PARTIAL";
        jdbc.update("UPDATE finedge_reconciliation_run SET status=?, ended_at=now(), partitions_verified=?, partitions_unverifiable=? WHERE recon_run_id=?", status, verified, unver, reconRunId);
        long gaps = ((Number) r.get("missing")).longValue() + ((Number) r.get("changed")).longValue();
        if (gaps > cfg.highThreshold())
            alerts.raise(AlertService.Type.HIGH_DISCREPANCY_COUNT, lc.dataset().id(), "ERROR", lc.dataset().id() + ": " + gaps + " missing/changed records detected");
        if (unver > 0) log.warn("Reconciliation {} for {} finished PARTIAL: {} partitions unverifiable", reconRunId, lc.dataset().id(), unver);
    }

    /** Re-applies one stored source record (manual approval path). Returns outcome text. */
    public String repairOne(long discrepancyId, String actor) {
        Map<String, Object> d = jdbc.queryForList("SELECT * FROM finedge_reconciliation_discrepancy WHERE discrepancy_id=?", discrepancyId).stream().findFirst()
                .orElseThrow(() -> new com.valuepicker.finedge.exception.FinedgeExceptions.NotFoundResourceException("Unknown discrepancy " + discrepancyId));
        if (!Boolean.TRUE.equals(d.get("repair_eligible")) || d.get("source_record") == null)
            throw new com.valuepicker.finedge.exception.FinedgeExceptions.ConflictException("Discrepancy " + discrepancyId + " is not eligible for repair (type " + d.get("difference_type") + ")");
        if ("REPAIRED".equals(d.get("repair_status"))) throw new com.valuepicker.finedge.exception.FinedgeExceptions.ConflictException("Already repaired");
        Dataset ds = datasetFor((String) d.get("dataset_id"));
        long reconRunId = ((Number) d.get("recon_run_id")).longValue();
        Long lastRun = jdbc.queryForObject("SELECT last_run_id FROM finedge_reconciliation_run WHERE recon_run_id=?", Long.class, reconRunId);
        Row row;
        try { row = Normalizer.toRow(ds.columns(), (ObjectNode) mapper.readTree(d.get("source_record").toString())); }
        catch (Exception e) { throw new com.valuepicker.finedge.exception.FinedgeExceptions.ConflictException("Stored source record invalid: " + e.getMessage()); }
        String outcome; String detail;
        try {
            tx.requiresNew(() -> upserter.upsert(ds, List.of(row), lastRun == null ? 0 : lastRun, true));
            Row after = readOne(ds, row);
            boolean ok = after != null && after.hash().equals(row.hash());
            outcome = ok ? "SUCCESS" : "VERIFICATION_FAILED"; detail = ok ? "upserted and re-verified" : "post-repair hash mismatch";
        } catch (RuntimeException ex) { outcome = "FAILED"; detail = ex.toString(); }
        boolean ok = outcome.equals("SUCCESS");
        String fo = outcome, fd = detail;
        tx.requiresNew(() -> {
            jdbc.update("INSERT INTO finedge_reconciliation_repair (discrepancy_id, recon_run_id, action, outcome, verified, detail, actor) VALUES (?,?,?,?,?,?,?)", discrepancyId, reconRunId, "UPSERT_FROM_SOURCE", fo, ok, fd, actor);
            jdbc.update("UPDATE finedge_reconciliation_discrepancy SET repair_status=?, resolved_at=CASE WHEN ? THEN now() END WHERE discrepancy_id=?", ok ? "REPAIRED" : "FAILED", ok, discrepancyId);
            if (ok) jdbc.update("UPDATE finedge_reconciliation_run SET repaired=repaired+1, unresolved=GREATEST(unresolved-1,0) WHERE recon_run_id=?", reconRunId);
        });
        metrics.repair(ds.id(), ok ? "success" : "failed", 1);
        return outcome;
    }

    private Row readOne(Dataset ds, Row expected) {
        Map<String, Object> keyVals = new LinkedHashMap<>();
        StringBuilder sql = new StringBuilder("SELECT " + ds.columns().stream().map(ColumnDef::column).collect(Collectors.joining(", ")) + " FROM " + ds.table() + " WHERE TRUE");
        List<Object> args = new ArrayList<>();
        for (ColumnDef c : ds.columns()) if (c.key()) { sql.append(" AND ").append(c.column()).append(" = ?"); args.add(expected.values().get(c.column())); }
        return jdbc.query(sql.toString(), rs -> {
            if (!rs.next()) return null;
            Map<String, Object> vals = new LinkedHashMap<>();
            for (ColumnDef c : ds.columns()) vals.put(c.column(), Normalizer.fromDb(c, rs.getObject(c.column())));
            return new Row(vals, Normalizer.businessKey(ds.columns(), vals), Normalizer.hash(ds.columns(), vals));
        }, args.toArray());
    }

    private final Map<String, Dataset> datasets = Datasets.all().stream().collect(Collectors.toMap(Dataset::id, d -> d));
    private Dataset datasetFor(String id) { return datasets.get(id); }
}
