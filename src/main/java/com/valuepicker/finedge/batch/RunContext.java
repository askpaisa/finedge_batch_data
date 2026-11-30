package com.valuepicker.finedge.batch;

import com.valuepicker.finedge.dataset.Dataset;
import com.valuepicker.finedge.persistence.DatasetSettings;

import java.time.LocalDate;
import java.util.concurrent.atomic.AtomicLong;

/** Immutable inputs + mutable counters for one execution. Counters are advisory; the DB is the source of truth. */
public final class RunContext {
    public final long runId; public final String runKey, mode; public final Dataset dataset; public final DatasetSettings settings;
    public final LocalDate from, to;
    public final AtomicLong read = new AtomicLong(), written = new AtomicLong(), changed = new AtomicLong(), rejected = new AtomicLong();
    public RunContext(long runId, String runKey, String mode, Dataset dataset, DatasetSettings settings, LocalDate from, LocalDate to) {
        this.runId = runId; this.runKey = runKey; this.mode = mode; this.dataset = dataset; this.settings = settings; this.from = from; this.to = to;
    }
    /** Only regular FULL/INCREMENTAL runs may move the incremental checkpoint; BACKFILL and REPAIR never do. */
    public boolean advancesWatermark() { return mode.equals("FULL") || mode.equals("INCREMENTAL"); }
}
