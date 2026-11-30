package com.valuepicker.finedge.batch;

import org.springframework.batch.core.Job;

/** Builds a fresh Spring Batch Job (with per-execution reader/processor/writer instances) for a run. */
public interface JobFactory {
    boolean supports(String jobType);
    Job build(LaunchContext ctx);
}
