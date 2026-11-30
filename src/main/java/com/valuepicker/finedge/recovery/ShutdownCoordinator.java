package com.valuepicker.finedge.recovery;

import com.valuepicker.finedge.batch.RunService;
import com.valuepicker.finedge.persistence.RunRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * SIGTERM handling: ask every local run to stop after its current chunk (Spring Batch STOPPED state, restartable), wait a bounded
 * time, and let the recovery queue resume them on another pod. If a run cannot stop in time, lease expiry covers it.
 */
@Component
public class ShutdownCoordinator implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(ShutdownCoordinator.class);
    private final RunRepository runs; private final RunService runService; private volatile boolean running;
    public ShutdownCoordinator(RunRepository runs, RunService runService) { this.runs = runs; this.runService = runService; }

    @Override public void start() { running = true; }
    @Override public boolean isRunning() { return running; }
    @Override public int getPhase() { return Integer.MAX_VALUE; }   // stopped first on shutdown

    @Override public void stop() {
        running = false;
        try {
            for (Map<String, Object> r : runs.runningOwnedByMe()) {
                try { runService.requestStop(((Number) r.get("run_id")).longValue(), "SHUTDOWN"); } catch (RuntimeException e) { log.warn("stop request failed: {}", e.toString()); }
            }
            long deadline = System.currentTimeMillis() + 30_000;
            while (System.currentTimeMillis() < deadline && !runs.runningOwnedByMe().isEmpty()) Thread.sleep(500);
            if (!runs.runningOwnedByMe().isEmpty()) log.warn("Shutdown: {} run(s) still active; lease expiry will trigger recovery", runs.runningOwnedByMe().size());
        } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        catch (RuntimeException e) { log.warn("shutdown coordination failed: {}", e.toString()); }
    }
}
