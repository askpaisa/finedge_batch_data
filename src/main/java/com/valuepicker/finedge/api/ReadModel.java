package com.valuepicker.finedge.api;

import com.valuepicker.finedge.exception.FinedgeExceptions.NotFoundResourceException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.*;

/** Read-only queries behind the monitoring/management GET endpoints. All SQL is static; user input is only ever bound as parameters. */
@Component
public class ReadModel {
    private final JdbcTemplate jdbc;
    public ReadModel(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    /** Simple dynamic filter builder: conditions are fixed strings, values are bound. */
    public static final class Q {
        final StringBuilder where = new StringBuilder(" WHERE TRUE"); final List<Object> args = new ArrayList<>();
        public Q eq(String col, Object v) { if (v != null) { where.append(" AND ").append(col).append(" = ?"); args.add(v); } return this; }
        public Q raw(String sql) { where.append(" AND ").append(sql); return this; }
        public Q cond(String sql, Object v) { if (v != null) { where.append(" AND ").append(sql); args.add(v); } return this; }
    }

    public Page<Map<String, Object>> page(String select, String from, Q q, String orderBy, int page, int size) {
        int s = Math.max(1, Math.min(size, 200)), p = Math.max(0, page);
        long total = jdbc.queryForObject("SELECT count(*) " + from + q.where, Long.class, q.args.toArray());
        List<Object> args = new ArrayList<>(q.args); args.add(s); args.add((long) p * s);
        return new Page<>(clean(jdbc.queryForList(select + " " + from + q.where + " ORDER BY " + orderBy + " LIMIT ? OFFSET ?", args.toArray())), p, s, total);
    }

    public Map<String, Object> one(String sql, String what, Object... args) {
        return clean(jdbc.queryForList(sql, args)).stream().findFirst().orElseThrow(() -> new NotFoundResourceException(what + " not found"));
    }
    public List<Map<String, Object>> list(String sql, Object... args) { return clean(jdbc.queryForList(sql, args)); }

    private static final com.fasterxml.jackson.databind.ObjectMapper JSON = new com.fasterxml.jackson.databind.ObjectMapper();

    /** Turns driver-specific values into plain JSON-friendly ones: SQL arrays -> lists, jsonb -> real JSON (not the driver's wrapper object). */
    static List<Map<String, Object>> clean(List<Map<String, Object>> rows) {
        for (Map<String, Object> row : rows) row.replaceAll((k, v) -> cleanValue(v));
        return rows;
    }
    static Object cleanValue(Object v) {
        try {
            if (v instanceof java.sql.Array a) return Arrays.asList((Object[]) a.getArray());
            if (v instanceof org.postgresql.util.PGobject o) {
                if (o.getValue() == null) return null;
                return ("json".equals(o.getType()) || "jsonb".equals(o.getType())) ? JSON.readTree(o.getValue()) : o.getValue();
            }
        } catch (Exception e) { return String.valueOf(v); }
        return v;
    }
    public JdbcTemplate jdbc() { return jdbc; }
}
