package com.valuepicker.finedge.dataset;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;

/** Extension point: one implementation per verified FineEdge dataset. */
public interface Dataset {
    String id();
    String table();
    String endpoint();
    List<ColumnDef> columns();
    List<String> dependsOn();
    /** Date column in {@link #table()} used for window filtering/affected_date; null when not date-based. */
    String dateColumn();
    /** True for date-range datasets whose partitions are windows; false for snapshots. */
    boolean dateRanged();

    /** True when FineEdge answering HTTP 404 for a partition means "nothing there" (date windows, optional per-company documents). */
    default boolean emptyOn404() { return dateRanged(); }

    /** True when the snapshot rows themselves carry "symbol" and must be filtered to the dataset's symbol allowlist (the symbol master). */
    default boolean rowAllowlist() { return false; }

    /** False when allowlisted symbols legitimately may be absent from a response (e.g. 'changed in the last 7 days' feeds). */
    default boolean allowlistMustAppear() { return true; }

    /** False for point-in-time feeds (live quotes) that change continuously and so cannot be meaningfully reconciled. */
    /** Days past today that scheduled (FULL/INCREMENTAL) runs also ask for; 0 = stop at today. */
    default int lookaheadDays() { return 0; }
    default boolean reconcilable() { return true; }

    /** Splits the requested window into fetchable partitions. */
    List<Partition> plan(PlanContext ctx);

    /** Fetches one partition. Rows returned are flat JSON objects whose fields match {@link ColumnDef#jsonField()}. */
    List<ObjectNode> fetch(ApiFetcher api, Partition partition);

    @FunctionalInterface
    interface ApiFetcher {
        JsonNode get(String pathTemplate, Map<String, String> pathVars, Map<String, String> query);
    }

    interface PlanContext {
        LocalDate from();
        LocalDate to();
        int windowDays();
        /** Reads a single text column from a reference table (e.g. symbols). */
        List<String> reference(String table, String column);
    }
}
