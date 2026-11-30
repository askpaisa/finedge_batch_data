package com.valuepicker.finedge.batch;

final class RunContextSnapshot {
    final long read, written, changed, rejected;
    RunContextSnapshot(long r, long w, long c, long j) { read = r; written = w; changed = c; rejected = j; }
}
