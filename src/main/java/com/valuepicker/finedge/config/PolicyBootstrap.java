package com.valuepicker.finedge.config;

import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/** Applies environment defaults to the DEFAULT retry policy until an operator customises it (precedence: DB value > environment). */
@Component
public class PolicyBootstrap {
    private final JdbcTemplate jdbc; private final FinedgeProperties p;
    public PolicyBootstrap(JdbcTemplate jdbc, FinedgeProperties p) { this.jdbc = jdbc; this.p = p; }

    @EventListener(ApplicationReadyEvent.class)
    public void apply() {
        var a = p.getApi(); var r = p.getRecovery();
        jdbc.update("""
                UPDATE finedge_retry_policy SET api_max_attempts=?, api_initial_delay_seconds=?, api_backoff_multiplier=?, api_max_delay_seconds=?,
                       recovery_max_attempts=?, recovery_delays_minutes=?, updated_at=now() WHERE policy_id='DEFAULT' AND NOT customized""",
                a.getMaxAttempts(), a.getInitialBackoffSeconds(), a.getBackoffMultiplier(), a.getMaxBackoffSeconds(), r.getMaxAttempts(), r.getDelaysMinutes());
    }
}
