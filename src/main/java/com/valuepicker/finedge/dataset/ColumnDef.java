package com.valuepicker.finedge.dataset;

/** One persisted column and how it maps from the FineEdge JSON field. */
public record ColumnDef(String column, String jsonField, ColType type, boolean key, boolean required, int scale) {
    public enum ColType { TEXT, NUMERIC, DATE, BIGINT, BOOLEAN, JSONB, TIMESTAMP }

    public static ColumnDef key(ColType t, String name) { return new ColumnDef(name, name, t, true, true, 0); }
    public static ColumnDef key(ColType t, String col, String json) { return new ColumnDef(col, json, t, true, true, 0); }
    public static ColumnDef text(String name) { return new ColumnDef(name, name, ColType.TEXT, false, false, 0); }
    public static ColumnDef bool(String name) { return new ColumnDef(name, name, ColType.BOOLEAN, false, false, 0); }
    public static ColumnDef bigint(String name) { return new ColumnDef(name, name, ColType.BIGINT, false, false, 0); }
    public static ColumnDef json(String name) { return new ColumnDef(name, name, ColType.JSONB, false, false, 0); }
    public static ColumnDef num(String name, int scale) { return new ColumnDef(name, name, ColType.NUMERIC, false, false, scale); }
    public static ColumnDef num(String col, String json, int scale) { return new ColumnDef(col, json, ColType.NUMERIC, false, false, scale); }
    public static ColumnDef ts(String col, String json) { return new ColumnDef(col, json, ColType.TIMESTAMP, false, false, 0); }
    public static ColumnDef keyTs(String col, String json) { return new ColumnDef(col, json, ColType.TIMESTAMP, true, true, 0); }
    public static ColumnDef keyDate(String col, String json) { return new ColumnDef(col, json, ColType.DATE, true, true, 0); }
    public static ColumnDef date(String col, String json) { return new ColumnDef(col, json, ColType.DATE, false, false, 0); }
}
