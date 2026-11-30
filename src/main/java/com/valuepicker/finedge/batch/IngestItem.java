package com.valuepicker.finedge.batch;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.valuepicker.finedge.dataset.Partition;
import com.valuepicker.finedge.dataset.Row;

/** One source record flowing through the step. {@code last} marks the final item of a partition (carried even for empty partitions with raw == null). */
public final class IngestItem {
    final Partition partition; final ObjectNode raw; final boolean last; Row row;
    IngestItem(Partition p, ObjectNode raw, boolean last) { this.partition = p; this.raw = raw; this.last = last; }
    IngestItem withRow(Row r) { IngestItem i = new IngestItem(partition, raw, last); i.row = r; return i; }
    IngestItem asMarker() { return new IngestItem(partition, null, last); }
}
