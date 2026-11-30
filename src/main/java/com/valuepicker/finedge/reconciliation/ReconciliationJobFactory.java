package com.valuepicker.finedge.reconciliation;

import com.valuepicker.finedge.batch.JobFactory;
import com.valuepicker.finedge.batch.LaunchContext;
import com.valuepicker.finedge.batch.RunLifecycleListener;
import com.valuepicker.finedge.dataset.Partition;
import com.valuepicker.finedge.persistence.RunRepository;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.repeat.RepeatStatus;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;

import java.util.Iterator;
import java.util.List;

/**
 * Job "finedge-reconcile-&lt;dataset&gt;". The tasklet handles ONE partition per invocation (CONTINUABLE) so each partition is its own
 * transaction, Spring Batch's stop signal is honoured between partitions, and a restart skips partitions already recorded in
 * finedge_reconciliation_result. Same retry/recovery framework as ingestion.
 */
@Component
public class ReconciliationJobFactory implements JobFactory {
    private final JobRepository jobRepository; private final PlatformTransactionManager tm; private final ReconciliationEngine engine; private final RunRepository runs;
    public ReconciliationJobFactory(JobRepository jobRepository, PlatformTransactionManager tm, ReconciliationEngine engine, RunRepository runs) {
        this.jobRepository = jobRepository; this.tm = tm; this.engine = engine; this.runs = runs;
    }
    @Override public boolean supports(String jobType) { return "RECONCILIATION".equals(jobType); }

    @Override public Job build(LaunchContext lc) {
        final class State { long reconRunId; ReconciliationEngine.Config cfg; String repairMode; Iterator<Partition> todo; }
        State st = new State();
        Step step = new StepBuilder("reconcile", jobRepository).tasklet((contribution, chunkContext) -> {
            if (st.todo == null) {
                st.cfg = engine.loadConfig(lc.dataset().id());
                st.reconRunId = engine.openRun(lc, st.cfg);
                st.repairMode = lc.params().getOrDefault("repairMode", st.cfg.repairMode());
                List<Partition> all = engine.plan(lc);
                var done = engine.donePartitions(st.reconRunId);
                engine.setTotals(st.reconRunId, all.size());
                st.todo = all.stream().filter(p -> !done.contains(p.key())).iterator();
            }
            if (st.todo.hasNext()) {
                engine.reconcilePartition(lc, st.reconRunId, st.cfg, st.repairMode, st.todo.next());
                return RepeatStatus.CONTINUABLE;
            }
            engine.finish(lc, st.reconRunId, st.cfg);
            return RepeatStatus.FINISHED;
        }, tm).build();
        return new JobBuilder("finedge-reconcile-" + lc.dataset().id().toLowerCase(), jobRepository)
                .listener(new RunLifecycleListener(lc.runId(), runs)).start(step).build();
    }
}
