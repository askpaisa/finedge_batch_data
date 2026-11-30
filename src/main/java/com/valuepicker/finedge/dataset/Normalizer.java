package com.valuepicker.finedge.dataset;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.util.*;

/**
 * Canonical normalisation used by BOTH ingestion and reconciliation so hashes are comparable.
 * Text is trimmed; numerics are rounded to the column scale and compared as plain decimals (7.50 == 7.5);
 * dates are ISO; JSON object keys are sorted. Nulls are a distinct token (null != empty string).
 */
public final class Normalizer {
    private static final ObjectMapper MAPPER = new ObjectMapper().enable(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    private static final List<DateTimeFormatter> DATE_FORMATS = List.of(
            DateTimeFormatter.ISO_LOCAL_DATE,
            new DateTimeFormatterBuilder().parseCaseInsensitive().appendPattern("dd-MMM-yyyy").toFormatter(Locale.ENGLISH),
            new DateTimeFormatterBuilder().parseCaseInsensitive().appendPattern("d-MMM-yyyy").toFormatter(Locale.ENGLISH),
            DateTimeFormatter.ofPattern("dd-MM-yyyy"),
            DateTimeFormatter.BASIC_ISO_DATE,
            DateTimeFormatter.ofPattern("dd/MM/yyyy"));

    private Normalizer() {}

    public static Row toRow(List<ColumnDef> columns, JsonNode src) {
        Map<String, Object> values = new LinkedHashMap<>();
        for (ColumnDef c : columns) {
            JsonNode n = src.get(c.jsonField());
            Object v;
            try { v = convert(c, n); }
            catch (RuntimeException e) { throw new RowValidationException("INVALID_" + c.type(), "Column " + c.column() + ": " + e.getMessage()); }
            if (v == null && (c.key() || c.required()))
                throw new RowValidationException("MISSING_REQUIRED", "Column " + c.column() + " is required but missing/blank");
            values.put(c.column(), v);
        }
        return new Row(values, businessKey(columns, values), hash(columns, values));
    }

    /** Converts a JSON node (source) into the canonical Java type for the column. */
    public static Object convert(ColumnDef c, JsonNode n) {
        if (n == null || n.isNull() || n.isMissingNode()) return null;
        switch (c.type()) {
            case TEXT: {
                String s = n.isValueNode() ? n.asText() : n.toString();
                s = s.trim();
                return s.isEmpty() ? null : s;
            }
            case NUMERIC: {
                BigDecimal b;
                if (n.isNumber()) b = n.decimalValue();
                else { String s = n.asText().trim(); if (s.isEmpty()) return null; b = new BigDecimal(s.replace(",", "")); }
                return b.setScale(c.scale(), RoundingMode.HALF_UP);
            }
            case BIGINT: {
                if (n.isIntegralNumber()) return n.longValue();
                BigDecimal b = n.isNumber() ? n.decimalValue() : new BigDecimal(n.asText().trim());
                return b.longValueExact();
            }
            case BOOLEAN: {
                if (n.isBoolean()) return n.booleanValue();
                String s = n.asText().trim().toLowerCase(Locale.ROOT);
                if (s.equals("true") || s.equals("1") || s.equals("y") || s.equals("yes")) return true;
                if (s.equals("false") || s.equals("0") || s.equals("n") || s.equals("no")) return false;
                throw new IllegalArgumentException("not a boolean: " + s);
            }
            case DATE: return parseDate(n.asText().trim());
            case TIMESTAMP: return parseInstant(n);
            case JSONB: return canonicalJson(n);
            default: throw new IllegalStateException();
        }
    }

    /** Converts a value read from PostgreSQL into the same canonical Java type. */
    public static Object fromDb(ColumnDef c, Object v) {
        if (v == null) return null;
        switch (c.type()) {
            case TEXT: return v.toString().trim().isEmpty() ? null : v.toString().trim();
            case NUMERIC: return ((BigDecimal) v).setScale(c.scale(), RoundingMode.HALF_UP);
            case BIGINT: return ((Number) v).longValue();
            case BOOLEAN: return (Boolean) v;
            case DATE: return v instanceof java.sql.Date d ? d.toLocalDate() : (LocalDate) v;
            case TIMESTAMP: return v instanceof java.sql.Timestamp t ? t.toInstant() : v instanceof java.time.OffsetDateTime o ? o.toInstant() : (java.time.Instant) v;
            case JSONB:
                try { return canonicalJson(MAPPER.readTree(v.toString())); } catch (Exception e) { throw new IllegalArgumentException(e); }
            default: throw new IllegalStateException();
        }
    }

    /** ISO-8601 with offset ("2026-11-06T15:59:58Z"), or epoch seconds as a number. */
    static java.time.Instant parseInstant(JsonNode n) {
        if (n.isIntegralNumber()) return java.time.Instant.ofEpochSecond(n.longValue());
        String s = n.asText().trim();
        if (s.isEmpty()) return null;
        if (s.matches("\\d{9,11}")) return java.time.Instant.ofEpochSecond(Long.parseLong(s));
        return OffsetDateTime.parse(s).toInstant();
    }

    public static LocalDate parseDate(String s) {
        if (s == null || s.isBlank()) return null;
        for (DateTimeFormatter f : DATE_FORMATS) {
            try { return LocalDate.parse(s, f); } catch (DateTimeParseException ignore) { /* next */ }
        }
        try { return OffsetDateTime.parse(s).toLocalDate(); } catch (DateTimeParseException ignore) { /* next */ }
        try { return LocalDateTime.parse(s).toLocalDate(); } catch (DateTimeParseException ignore) { /* next */ }
        throw new IllegalArgumentException("unparseable date '" + s + "'");
    }

    public static String canonical(ColumnDef c, Object v) {
        if (v == null) return "∅";
        return switch (c.type()) {
            case NUMERIC -> {
                BigDecimal b = (BigDecimal) v;
                yield b.signum() == 0 ? "0" : b.stripTrailingZeros().toPlainString();
            }
            default -> v.toString();
        };
    }

    public static String businessKey(List<ColumnDef> columns, Map<String, Object> values) {
        StringJoiner j = new StringJoiner("|");
        for (ColumnDef c : columns) if (c.key()) j.add(canonical(c, values.get(c.column())));
        return j.toString();
    }

    public static String hash(List<ColumnDef> columns, Map<String, Object> values) {
        StringBuilder sb = new StringBuilder();
        for (ColumnDef c : columns) sb.append(c.column()).append('=').append(canonical(c, values.get(c.column()))).append('\n');
        return sha256(sb.toString());
    }

    /** Names of columns whose canonical values differ. */
    public static List<String> changedFields(List<ColumnDef> columns, Map<String, Object> a, Map<String, Object> b) {
        List<String> out = new ArrayList<>();
        for (ColumnDef c : columns)
            if (!canonical(c, a.get(c.column())).equals(canonical(c, b.get(c.column())))) out.add(c.column());
        return out;
    }

    /**
     * Canonical JSON: object keys sorted, array order preserved, numbers rendered as plain stripped decimals (100.50 == 100.5 == 1.005E+2),
     * so the same document hashes identically whether it came from the API or was read back from a jsonb column.
     */
    static String canonicalJson(JsonNode n) {
        StringBuilder sb = new StringBuilder();
        writeCanonical(n, sb);
        return sb.toString();
    }

    private static void writeCanonical(JsonNode n, StringBuilder sb) {
        if (n.isObject()) {
            TreeSet<String> names = new TreeSet<>(); n.fieldNames().forEachRemaining(names::add);
            sb.append('{'); boolean first = true;
            for (String k : names) {
                if (!first) sb.append(','); first = false;
                sb.append(com.fasterxml.jackson.databind.node.TextNode.valueOf(k)).append(':'); writeCanonical(n.get(k), sb);
            }
            sb.append('}');
        } else if (n.isArray()) {
            sb.append('['); boolean first = true;
            for (JsonNode e : n) { if (!first) sb.append(','); first = false; writeCanonical(e, sb); }
            sb.append(']');
        } else if (n.isNumber()) {
            BigDecimal b = n.decimalValue();
            sb.append(b.signum() == 0 ? "0" : b.stripTrailingZeros().toPlainString());
        } else sb.append(n.toString());   // string (escaped), boolean, null
    }

    public static String sha256(String s) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder();
            for (byte b : d) sb.append(String.format("%02x", b));
            return sb.toString();
        } catch (Exception e) { throw new IllegalStateException(e); }
    }
}
