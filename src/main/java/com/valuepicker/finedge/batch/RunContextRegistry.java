package com.valuepicker.finedge.batch;

import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;

/** Bridges per-execution counters (held by RunContext inside the Job) to completion handling. */
final class RunContextRegistry {
    private static final Map<Long, RunContext> active = new ConcurrentHashMap<>();
    private RunContextRegistry() {}
    static void register(RunContext c) { active.put(c.runId, c); }
    static RunContextSnapshot take(long runId) {
        RunContext c = active.remove(runId);
        return c == null ? new RunContextSnapshot(0, 0, 0, 0) : new RunContextSnapshot(c.read.get(), c.written.get(), c.changed.get(), c.rejected.get());
    }
}
