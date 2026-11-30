package com.valuepicker.finedge.batch;

import com.valuepicker.finedge.persistence.RunRepository;
import org.slf4j.MDC;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobExecutionListener;

/** Publishes the Spring Batch ids on our run row as soon as the execution exists (so stop/restart APIs can find it). */
public class RunLifecycleListener implements JobExecutionListener {
    private final long runId; private final RunRepository runs;
    public RunLifecycleListener(long runId, RunRepository runs) { this.runId = runId; this.runs = runs; }
    @Override public void beforeJob(JobExecution je) {
        runs.attachBatchIds(runId, je.getJobInstance().getInstanceId(), je.getId());
        MDC.put("batchExecutionId", String.valueOf(je.getId()));
    }
}
