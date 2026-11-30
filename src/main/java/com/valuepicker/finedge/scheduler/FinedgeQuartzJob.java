package com.valuepicker.finedge.scheduler;

import org.quartz.DisallowConcurrentExecution;
import org.quartz.Job;
import org.quartz.JobExecutionContext;
import org.springframework.beans.factory.annotation.Autowired;

/** Thin Quartz bridge: Quartz decides WHEN (clustered, exactly one node fires); JobTriggerService decides WHAT. */
@DisallowConcurrentExecution
public class FinedgeQuartzJob implements Job {
    @Autowired private JobTriggerService trigger;
    @Override public void execute(JobExecutionContext ctx) {
        trigger.fireScheduled(ctx.getJobDetail().getKey().getName());
    }
}
