package com.valuepicker.finedge.config;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.valuepicker.finedge.client.FinedgeClient;
import com.valuepicker.finedge.client.ClusterRateLimiter;
import com.valuepicker.finedge.client.RateLimiter;
import com.valuepicker.finedge.client.Throttle;
import com.valuepicker.finedge.persistence.ErrorRecorder;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.flyway.FlywayMigrationStrategy;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class AppConfig {
    private static final Logger log = LoggerFactory.getLogger(AppConfig.class);

    /**
     * One limiter for every worker in every pod. Default: cluster-wide through PostgreSQL at rate-limit-per-minute x headroom (300 x 0.8 = 240/min);
     * the per-pod limiter is the degraded fallback (and the mode when cluster-rate-limit=false).
     */
    @Bean Throttle finedgeRateLimiter(FinedgeProperties p, org.springframework.jdbc.core.JdbcTemplate jdbc, com.valuepicker.finedge.persistence.Tx tx) {
        var a = p.getApi();
        double perMinute = a.getRateLimitPerMinute() * a.getRateLimitHeadroom();
        RateLimiter local = new RateLimiter(Math.min(a.getRequestsPerSecond(), perMinute / 60.0));
        if (!a.isClusterRateLimit()) { log.info("API rate limit: per-pod {} calls/s", a.getRequestsPerSecond()); return local; }
        log.info("API rate limit: cluster-wide {} calls/min ({} x {} headroom), shared by all pods", perMinute, a.getRateLimitPerMinute(), a.getRateLimitHeadroom());
        return new ClusterRateLimiter(jdbc, tx, "finedge-api", perMinute, local);
    }

    @Bean FinedgeClient finedgeClient(FinedgeProperties p, Throttle limiter, MeterRegistry meters, ErrorRecorder errors) {
        ObjectMapper exact = new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);   // financial values must not pass through double
        if (p.getApi().getApiKey().isBlank()) log.warn("FINEDGE_API_KEY is not set: all FineEdge calls and job launches will be refused until it is configured");
        return new FinedgeClient(p.getApi().getBaseUrl(), p.getApi().getApiKey(), p.getApi().getConnectTimeout(), limiter, exact, meters, errors::apiCall);
    }

    /**
     * Migration safety: production schema changes require an explicit confirmation flag. In Kubernetes migrations run once, in a
     * dedicated Job (profile "migrate"); application pods run with flyway disabled so replicas never race on schema changes.
     */
    @Bean FlywayMigrationStrategy flywayStrategy(FinedgeProperties p, org.springframework.core.env.Environment env) {
        return flyway -> {
            boolean confirmed = env.getProperty("finedge.migrate-confirmed", Boolean.class, false);
            if ("production".equalsIgnoreCase(p.getEnvironment()) && !confirmed)
                throw new IllegalStateException("Refusing to run Flyway migrations in production without FINEDGE_MIGRATE_CONFIRMED=true");
            log.info("Running Flyway migrations (environment={}, history table={})", p.getEnvironment(), flyway.getConfiguration().getTable());
            flyway.migrate();
        };
    }
}
