package com.valuepicker.finedge.monitoring;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
public class FinedgeMetrics {
    private final MeterRegistry r;
    public FinedgeMetrics(MeterRegistry r) { this.r = r; }

    public void records(String dataset, String type, long n) { if (n > 0) Counter.builder("finedge.records").tag("dataset", dataset).tag("type", type).register(r).increment(n); }
    public void jobFinished(String job, String status, Duration d) {
        Counter.builder("finedge.job.executions").tag("job", job).tag("status", status).register(r).increment();
        Timer.builder("finedge.job.duration").tag("job", job).register(r).record(d);
    }
    public void recoveryAttempt(String job) { Counter.builder("finedge.retry.attempts").tag("job", job).register(r).increment(); }
    public void permanentFailure(String job) { Counter.builder("finedge.job.permanent_failures").tag("job", job).register(r).increment(); }
    public void discrepancy(String dataset, String type, long n) { if (n > 0) Counter.builder("finedge.reconciliation.discrepancies").tag("dataset", dataset).tag("type", type).register(r).increment(n); }
    public void repair(String dataset, String outcome, long n) { if (n > 0) Counter.builder("finedge.reconciliation.repairs").tag("dataset", dataset).tag("outcome", outcome).register(r).increment(n); }
    public MeterRegistry registry() { return r; }
}
