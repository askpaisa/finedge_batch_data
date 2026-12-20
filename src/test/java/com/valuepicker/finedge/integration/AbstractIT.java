package com.valuepicker.finedge.integration;

import com.valuepicker.finedge.batch.RunService;
import com.valuepicker.finedge.batch.RunService.LaunchRequest;
import com.valuepicker.finedge.recovery.RecoveryService;
import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Shared Spring context + PostgreSQL + scripted FineEdge mock. PostgreSQL comes from FINEDGE_TEST_JDBC_URL (+ FINEDGE_TEST_DB_USER/PASSWORD)
 * or, when unset, from Testcontainers (needs Docker). Each JVM run uses its own schema, dropped at exit.
 */
@SpringBootTest
@ActiveProfiles("test")
public abstract class AbstractIT {
    static final String SCHEMA = "it_" + Long.toString(System.currentTimeMillis(), 36);
    static final MockWebServer MOCK = new MockWebServer();
    static final Map<String, Function<RecordedRequest, MockResponse>> ROUTES = new ConcurrentHashMap<>();
    static final Map<String, AtomicInteger> HITS = new ConcurrentHashMap<>();
    static final List<RecordedRequest> REQUESTS = Collections.synchronizedList(new ArrayList<>());
    static String jdbcUrl, dbUser, dbPassword;
    static boolean dbAvailable;

    static {
        try {
            String url = System.getenv("FINEDGE_TEST_JDBC_URL");
            if (url != null) {
                jdbcUrl = url; dbUser = Optional.ofNullable(System.getenv("FINEDGE_TEST_DB_USER")).orElse("postgres"); dbPassword = Optional.ofNullable(System.getenv("FINEDGE_TEST_DB_PASSWORD")).orElse("");
            } else {
                var pg = new org.testcontainers.containers.PostgreSQLContainer<>("postgres:16-alpine"); pg.start();
                jdbcUrl = pg.getJdbcUrl(); dbUser = pg.getUsername(); dbPassword = pg.getPassword();
            }
            try (Connection c = DriverManager.getConnection(jdbcUrl, dbUser, dbPassword); Statement s = c.createStatement()) { s.execute("CREATE SCHEMA " + SCHEMA); }
            Runtime.getRuntime().addShutdownHook(new Thread(() -> { try (Connection c = DriverManager.getConnection(jdbcUrl, dbUser, dbPassword); Statement s = c.createStatement()) { s.execute("DROP SCHEMA " + SCHEMA + " CASCADE"); } catch (Exception ignore) { } }));
            MOCK.setDispatcher(new Dispatcher() {
                @Override public MockResponse dispatch(RecordedRequest r) {
                    REQUESTS.add(r);
                    String path = r.getRequestUrl().encodedPath();
                    HITS.computeIfAbsent(path, k -> new AtomicInteger()).incrementAndGet();
                    var h = ROUTES.get(path);
                    if (h == null) for (var e : ROUTES.entrySet()) if (path.startsWith(e.getKey()) && e.getKey().endsWith("/")) h = e.getValue();
                    return h == null ? new MockResponse().setResponseCode(404).setBody("\"no route\"") : h.apply(r);
                }
            });
            MOCK.start();
            dbAvailable = true;
        } catch (Throwable t) { System.err.println("Integration DB unavailable: " + t); dbAvailable = false; }
    }

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        if (!dbAvailable) return;
        String url = jdbcUrl + (jdbcUrl.contains("?") ? "&" : "?") + "currentSchema=" + SCHEMA;
        r.add("spring.datasource.url", () -> url); r.add("spring.datasource.username", () -> dbUser); r.add("spring.datasource.password", () -> dbPassword);
        r.add("spring.flyway.schemas", () -> SCHEMA); r.add("spring.flyway.default-schema", () -> SCHEMA); r.add("spring.flyway.baseline-on-migrate", () -> "false");
        r.add("finedge.api.base-url", () -> MOCK.url("/").toString());
        r.add("spring.quartz.auto-startup", () -> "false");
    }

    @Autowired protected JdbcTemplate jdbc;
    @Autowired protected RunService runService;
    @Autowired protected RecoveryService recovery;

    static String body(String json) { return json; }
    protected static MockResponse json(String body) { return new MockResponse().setHeader("Content-Type", "application/json").setBody(body); }

    static List<Map<String, Object>> scheduleSeed;

    @BeforeEach
    void resetState() {
        assumeTrue(dbAvailable, "no PostgreSQL available for integration tests");
        ROUTES.clear(); HITS.clear(); REQUESTS.clear();
        installDefaultRoutes();
        jdbc.execute("""
                TRUNCATE finedge_ingestion_run, finedge_ingestion_checkpoint, finedge_checkpoint_history, finedge_api_request_log, finedge_ingestion_error, finedge_retry_queue,
                         finedge_job_recovery_log, finedge_reconciliation_run, finedge_reconciliation_result, finedge_reconciliation_discrepancy, finedge_reconciliation_repair,
                         finedge_data_quality_issue, finedge_raw_payload, finedge_audit_log, finedge_alert_event,
                         finedge_stock_symbol, finedge_market_holiday, finedge_index_master, finedge_corporate_action, finedge_symbol_change, finedge_name_change,
                         finedge_daily_quote, finedge_index_price_daily,
                         finedge_company_profile, finedge_dividend, finedge_company_report, finedge_price_ratio_daily, finedge_daily_quote_v1, finedge_live_quote, finedge_peer, finedge_company_announcement, finedge_credit_rating, finedge_investor_presentation, finedge_index_valuation_daily, finedge_index_price_return, finedge_index_daily_feed, finedge_sector_member, finedge_company_document, finedge_ipo_calendar, finedge_results_calendar, finedge_data_refresh, finedge_commodity, finedge_commodity_price, finedge_commodity_pct_change,
                         finedge_batch_job_instance, finedge_batch_job_execution, finedge_batch_job_execution_params, finedge_batch_step_execution,
                         finedge_batch_job_execution_context, finedge_batch_step_execution_context CASCADE""");
        jdbc.update("UPDATE finedge_dataset_config SET watermark_date=NULL, last_success_at=NULL, last_success_run_id=NULL, enabled=TRUE, dq_policy='QUARANTINE', lookback_days=7, symbol_allowlist=NULL, window_days=CASE dataset_id WHEN 'CORPORATE_ACTIONS' THEN 30 WHEN 'SYMBOL_CHANGES' THEN 90 WHEN 'NAME_CHANGES' THEN 90 ELSE 365 END");
        jdbc.update("UPDATE finedge_reconciliation_config SET repair_mode='REPORT_ONLY', auto_repair_max_ratio=0.2, enabled=TRUE, window_days=30, detect_extra_records=(dataset_id IN ('STOCK_SYMBOLS','INDEX_MASTER'))");
        jdbc.update("UPDATE finedge_retry_policy SET api_max_attempts=3, api_initial_delay_seconds=0, recovery_delays_minutes='0,0,0', recovery_max_attempts=3, step_retry_limit=3, customized=TRUE");
        jdbc.update("UPDATE finedge_job_config SET enabled=TRUE");
        if (scheduleSeed == null) scheduleSeed = jdbc.queryForList("SELECT * FROM finedge_job_schedule");
        for (var r : scheduleSeed) jdbc.update("UPDATE finedge_job_schedule SET cron_expression=?, time_zone=?, enabled=?, start_at=NULL, end_at=NULL, mode=?, misfire_policy=? WHERE job_id=?",
                r.get("cron_expression"), r.get("time_zone"), r.get("enabled"), r.get("mode"), r.get("misfire_policy"), r.get("job_id"));
    }

    // ---- default FineEdge mock (shapes taken from the OpenAPI spec) ----
    static String quotesJson(String symbol, String year, String close) {
        StringBuilder sb = new StringBuilder("{\"symbol\":\"" + symbol + "\",\"ticker\":\"500875\",\"price\":[");
        for (int d = 2; d <= 5; d++) sb.append(d > 2 ? "," : "").append("{\"quotes_date\":\"").append(year).append("-11-0").append(d).append("\",\"open\":100.5,\"high\":101,\"low\":99.25,\"close\":")
                .append(close).append(",\"prev_close\":99,\"change_pct\":1.13,\"volume\":").append(1000 * d).append("}");
        return sb.append("]}").toString();
    }

    protected void installDefaultRoutes() {
        ROUTES.put("/api/v1/stock-symbols", r -> json("[{\"symbol\":\"ITC\",\"nse_code\":\"ITC\",\"bse_code\":\"500875\",\"name\":\"ITC Ltd\",\"consolidated_ind\":true},{\"symbol\":\"RELIANCE\",\"nse_code\":\"RELIANCE\",\"bse_code\":\"500325\",\"name\":\"Reliance Industries\",\"consolidated_ind\":true}]"));
        ROUTES.put("/api/v1/holidays-calendar", r -> json("[{\"description\":\"Republic Day\",\"trading_date\":\"26-Jan-2026\",\"week_day\":\"Monday\"}]"));
        ROUTES.put("/api/v1/index/master", r -> json("[{\"index_symbol\":\"NIF50\",\"index_name\":\"Nifty 50\",\"exchange\":\"NSE\",\"index_type\":\"equity\",\"index_sub_type\":\"Broad Market Indices\",\"market_cap\":20766295.02,\"constituents\":[\"ITC\",\"RELIANCE\"],\"description\":\"\",\"rebalance_frequency\":\"\"}]"));
        ROUTES.put("/api/v1/corporate-actions/all", r -> {   // honours from_date/to_date like the documented API
            var from = java.time.LocalDate.parse(r.getRequestUrl().queryParameter("from_date")); var to = java.time.LocalDate.parse(r.getRequestUrl().queryParameter("to_date"));
            var ex = java.time.LocalDate.of(2026, 6, 4);
            return json(ex.isBefore(from) || ex.isAfter(to) ? "[]" : "[{\"action\":\"dividend\",\"adj_amount\":7.5,\"amount\":7.5,\"dividend_type\":\"final dividend\",\"ex_date\":\"04-Jun-2026\",\"subject\":\"Final Dividend - Rs. - 7.5\",\"symbol\":\"ITC\",\"timestamp_unix\":1717459200}]");
        });
        ROUTES.put("/api/v1/symbol-changes", r -> json("[]"));
        ROUTES.put("/api/v1/name-changes", r -> json("[]"));
        ROUTES.put("/api/v1/index/market-price/historical", r -> json("{\"index_symbol\":\"NIF50\",\"rows\":[{\"index_symbol\":\"NIF50\",\"quote_date\":\"" + r.getRequestUrl().queryParameter("from_date") + "\",\"open_price\":25669.05,\"high_price\":25813.15,\"low_price\":25473.4,\"close_price\":25790.25,\"points_change\":106.95,\"change_pct\":0.42,\"turnover\":23874.45,\"volume\":275757280}]}"));
        ROUTES.put("/api/v2/daily-quotes/", r -> {
            String sym = r.getRequestUrl().pathSegments().get(3); String year = r.getRequestUrl().queryParameter("from");
            return json(quotesJson(sym, year, "100.125"));
        });
    }

    // ---- helpers ----
    protected long launch(String jobId, String mode) { return launch(jobId, mode, Map.of()); }
    protected long launch(String jobId, String mode, Map<String, String> extra) {
        Map<String, String> p = new TreeMap<>(extra); p.put("mode", mode);
        return runService.launch(LaunchRequest.of(jobId, "MANUAL", p)).runId();
    }
    protected String awaitRun(long runId) {
        long end = System.currentTimeMillis() + 60_000;
        while (System.currentTimeMillis() < end) {
            String s = jdbc.queryForObject("SELECT status FROM finedge_ingestion_run WHERE run_id=?", String.class, runId);
            if (!"RUNNING".equals(s)) { sleep(150); return s; }   // small grace so completion events finish
            sleep(100);
        }
        throw new AssertionError("run " + runId + " did not finish");
    }
    protected String run(String jobId, String mode) { return awaitRun(launch(jobId, mode)); }
    protected static void sleep(long ms) { try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); } }
    protected int hits(String path) { var a = HITS.get(path); return a == null ? 0 : a.get(); }
    protected long count(String table) { return jdbc.queryForObject("SELECT count(*) FROM " + table, Long.class); }
    protected void loadReferenceData() {
        org.assertj.core.api.Assertions.assertThat(run("ingest-stock_symbols", "FULL")).isEqualTo("COMPLETED");
        org.assertj.core.api.Assertions.assertThat(run("ingest-index_master", "FULL")).isEqualTo("COMPLETED");
    }
}
