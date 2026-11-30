package com.valuepicker.finedge.integration;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@AutoConfigureMockMvc
class ApiSecurityIT extends AbstractIT {
    @Autowired MockMvc mvc;
    static final String API = "/api/v1/finedge";

    ResultActions as(String user, MockHttpServletRequestBuilder b) throws Exception { return mvc.perform((user == null ? b : b.with(httpBasic(user, "pw"))).contentType(MediaType.APPLICATION_JSON)); }
    void idle() { for (int i = 0; i < 300; i++) { if (jdbc.queryForObject("SELECT count(*) FROM finedge_ingestion_run WHERE status='RUNNING'", Long.class) == 0) break; sleep(100); } sleep(200); }

    @Test void unauthenticatedAndBadCredentialsAreRejected() throws Exception {
        as(null, get(API + "/jobs")).andExpect(status().isUnauthorized());
        mvc.perform(get(API + "/jobs").with(httpBasic("admin", "wrong"))).andExpect(status().isUnauthorized());
    }

    @Test void healthProbesArePublic_otherActuatorEndpointsAreNot() throws Exception {
        as(null, get("/actuator/health/liveness")).andExpect(status().isOk());
        as(null, get("/actuator/health/readiness")).andExpect(status().isOk());
        as(null, get("/actuator/metrics")).andExpect(status().isUnauthorized());
        as("monitor", get("/actuator/metrics")).andExpect(status().isOk());
        as("monitor", get("/no/such/endpoint")).andExpect(status().isForbidden());   // unmapped paths are denied by default
        as("monitor", get(API + "/nope")).andExpect(status().isNotFound()).andExpect(jsonPath("$.error").value("NOT_FOUND"));
        as("monitor", patch(API + "/jobs")).andExpect(status().isForbidden());
    }

    @Test void rolesGateEachCapability() throws Exception {
        as("monitor", get(API + "/jobs")).andExpect(status().isOk());
        as("monitor", post(API + "/jobs/ingest-holidays/execute").content("{}")).andExpect(status().isForbidden());
        as("executor", get(API + "/jobs")).andExpect(status().isOk());                       // execution implies monitoring
        as("executor", put(API + "/jobs/ingest-holidays/schedule").content("{\"enabled\":false}")).andExpect(status().isForbidden());
        as("executor", post(API + "/jobs/ingest-corporate_actions/backfill").content("{\"fromDate\":\"2025-01-01\",\"toDate\":\"2025-01-31\"}")).andExpect(status().isForbidden());
        as("scheduler", post(API + "/jobs/ingest-holidays/pause")).andExpect(status().isOk());
        as("scheduler", post(API + "/jobs/ingest-holidays/execute").content("{}")).andExpect(status().isForbidden());
        as("executor", put(API + "/reconciliation/config/STOCK_SYMBOLS").content("{\"repair_mode\":\"AUTO_REPAIR_SAFE\"}")).andExpect(status().isForbidden());
        as("repairer", put(API + "/reconciliation/config/STOCK_SYMBOLS").content("{\"repair_mode\":\"AUTO_REPAIR_SAFE\"}")).andExpect(status().isOk());
        as("scheduler", post(API + "/reconciliation/discrepancies/1/repair")).andExpect(status().isForbidden());
        as("executor", put(API + "/retry-policies/DEFAULT").content("{}")).andExpect(status().isForbidden());
        as("admin", put(API + "/retry-policies/DEFAULT").content("{\"recoveryMaxAttempts\":3}")).andExpect(status().isOk());
        as("admin", delete(API + "/jobs/ingest-holidays")).andExpect(status().isForbidden());   // unknown/unsupported routes are denied
    }

    @Test void manualExecutionReturnsAnExecutionIdImmediately_andCanBeInspected() throws Exception {
        String body = as("executor", post(API + "/jobs/ingest-holidays/execute").content("{}")).andExpect(status().isAccepted())
                .andExpect(jsonPath("$.executionId").isNumber()).andExpect(jsonPath("$.status").value("RUNNING")).andReturn().getResponse().getContentAsString();
        long id = new com.fasterxml.jackson.databind.ObjectMapper().readTree(body).get("executionId").asLong();
        idle();
        as("monitor", get(API + "/executions/" + id)).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("COMPLETED"))
                .andExpect(jsonPath("$.steps[0].step_name").value("ingest")).andExpect(jsonPath("$.records_written").value(1));
        as("monitor", get(API + "/jobs/ingest-holidays/executions")).andExpect(jsonPath("$.total").value(1));
        as("monitor", get(API + "/executions?status=completed&dataset=holidays")).andExpect(jsonPath("$.items.length()").value(1));
    }

    @Test void secondExecuteWhileRunningIsAConflict() throws Exception {
        ROUTES.put("/api/v1/holidays-calendar", r -> json("[]").setBodyDelay(1500, java.util.concurrent.TimeUnit.MILLISECONDS));
        as("executor", post(API + "/jobs/ingest-holidays/execute").content("{}")).andExpect(status().isAccepted());
        as("executor", post(API + "/jobs/ingest-holidays/execute").content("{}")).andExpect(status().isConflict()).andExpect(jsonPath("$.error").value("CONFLICT"));
        idle();
    }

    @Test void errorsUseOneConsistentShape_withoutStackTraces() throws Exception {
        String r = as("monitor", get(API + "/jobs/nope")).andExpect(status().isNotFound()).andExpect(jsonPath("$.error").value("NOT_FOUND"))
                .andExpect(jsonPath("$.correlationId").isNotEmpty()).andExpect(jsonPath("$.path").value(API + "/jobs/nope")).andReturn().getResponse().getContentAsString();
        assertThat(r).doesNotContain("Exception").doesNotContain("at com.");
        as("scheduler", put(API + "/jobs/ingest-holidays/schedule").content("{\"cronExpression\":\"nonsense\"}")).andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("BAD_REQUEST"));
        as("backfiller", post(API + "/jobs/ingest-corporate_actions/backfill").content("{}")).andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("VALIDATION_FAILED"));
        as("executor", post(API + "/jobs/ingest-holidays/execute").content("{bad json")).andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("INVALID_REQUEST"));
        as("monitor", get(API + "/executions/abc")).andExpect(status().isBadRequest());
    }

    @Test void correlationIdIsPropagated_andUntrustedValuesAreReplaced() throws Exception {
        mvc.perform(get(API + "/jobs").with(httpBasic("monitor", "pw")).header("X-Correlation-Id", "trace-123")).andExpect(header().string("X-Correlation-Id", "trace-123"));
        var res = mvc.perform(get(API + "/jobs").with(httpBasic("monitor", "pw")).header("X-Correlation-Id", "bad value\nwith newline")).andReturn().getResponse();
        assertThat(res.getHeader("X-Correlation-Id")).matches("[0-9a-f-]{36}");
    }

    @Test void backfillValidatesAgainstWhatTheDatasetSupports() throws Exception {
        as("backfiller", post(API + "/jobs/ingest-stock_symbols/backfill").content("{\"fromDate\":\"2025-01-01\",\"toDate\":\"2025-01-31\"}")).andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value(org.hamcrest.Matchers.containsString("snapshot")));
        as("backfiller", post(API + "/jobs/ingest-corporate_actions/backfill").content("{\"fromDate\":\"2025-02-01\",\"toDate\":\"2025-01-01\"}")).andExpect(status().isBadRequest());
        as("backfiller", post(API + "/jobs/ingest-corporate_actions/backfill").content("{\"fromDate\":\"2025-01-01\",\"toDate\":\"2999-01-01\"}")).andExpect(status().isBadRequest());
        as("backfiller", post(API + "/jobs/ingest-corporate_actions/backfill").content("{\"fromDate\":\"2025-01-01\",\"toDate\":\"2025-03-31\",\"mode\":\"BACKFILL\"}")).andExpect(status().isAccepted());
        idle();
        assertThat(jdbc.queryForObject("SELECT mode||':'||status FROM finedge_ingestion_run", String.class)).isEqualTo("BACKFILL:COMPLETED");
    }

    @Test void pauseResumeAndScheduleUpdateAreAudited() throws Exception {
        as("scheduler", put(API + "/jobs/ingest-holidays/schedule").content("{\"cronExpression\":\"0 0 9 * * ?\",\"timeZone\":\"Asia/Kolkata\"}")).andExpect(status().isOk()).andExpect(jsonPath("$.cron_expression").value("0 0 9 * * ?"));
        as("scheduler", post(API + "/jobs/ingest-holidays/pause")).andExpect(jsonPath("$.enabled").value(false));
        as("scheduler", post(API + "/jobs/ingest-holidays/resume")).andExpect(jsonPath("$.enabled").value(true));
        assertThat(jdbc.queryForList("SELECT action FROM finedge_audit_log ORDER BY audit_id", String.class)).containsExactly("SCHEDULE_UPDATE", "JOB_PAUSE", "JOB_RESUME");
        assertThat(jdbc.queryForObject("SELECT DISTINCT actor FROM finedge_audit_log", String.class)).isEqualTo("scheduler");
    }

    @Test void listsArePaginated_andFilterable() throws Exception {
        as("monitor", get(API + "/jobs?size=5&page=1")).andExpect(jsonPath("$.items.length()").value(5)).andExpect(jsonPath("$.total").value(92)).andExpect(jsonPath("$.page").value(1));
        as("monitor", get(API + "/jobs?type=reconciliation")).andExpect(jsonPath("$.total").value(46));
        as("monitor", get(API + "/jobs?size=100000")).andExpect(jsonPath("$.size").value(200));
        as("monitor", get(API + "/jobs/ingest-holidays")).andExpect(jsonPath("$.schedule.cron_expression").value("0 10 7 ? * MON")).andExpect(jsonPath("$.dataset.dataset_id").value("HOLIDAYS"));
    }

    @Test void monitoringRecoveryAndReconciliationEndpointsAnswerTheOperationalQuestions() throws Exception {
        run("ingest-stock_symbols", "FULL");
        for (String p : new String[]{"/datasets", "/datasets/STOCK_SYMBOLS/freshness", "/monitoring/summary", "/monitoring/failed-jobs", "/monitoring/next-executions", "/retries",
                "/recovery/summary", "/reconciliation/config", "/reconciliation/runs", "/reconciliation/summary", "/executions"})
            as("monitor", get(API + p)).andExpect(status().isOk());
        as("monitor", get(API + "/datasets/STOCK_SYMBOLS/freshness")).andExpect(jsonPath("$.stale").value(false)).andExpect(jsonPath("$.last_run.status").value("COMPLETED"));
        as("monitor", get(API + "/datasets")).andExpect(jsonPath("$.length()").value(46));
        as("monitor", get(API + "/monitoring/summary")).andExpect(jsonPath("$.stale_datasets").isArray()).andExpect(jsonPath("$.retries_pending").isArray());
        as("monitor", get(API + "/reconciliation/config")).andExpect(jsonPath("$[0].repair_mode").value("REPORT_ONLY"));
    }

    @Test void retryManagementEndpoints() throws Exception {
        ROUTES.put("/api/v1/stock-symbols", r -> new okhttp3.mockwebserver.MockResponse().setResponseCode(500));
        run("ingest-stock_symbols", "FULL");
        long id = jdbc.queryForObject("SELECT retry_id FROM finedge_retry_queue", Long.class);
        as("monitor", get(API + "/retries?status=pending&job=ingest-stock_symbols")).andExpect(jsonPath("$.total").value(1));
        as("monitor", get(API + "/retries?failureType=SOURCE_UNAVAILABLE")).andExpect(jsonPath("$.total").value(1));
        as("monitor", get(API + "/retries?dataset=DAILY_QUOTES")).andExpect(jsonPath("$.total").value(0));
        as("monitor", get(API + "/retries/" + id)).andExpect(jsonPath("$.recovery_log[0].action").value("ENQUEUED"));
        as("executor", post(API + "/retries/" + id + "/cancel")).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("CANCELLED"));
        as("executor", post(API + "/retries/" + id + "/cancel")).andExpect(status().isConflict());
        as("executor", post(API + "/retries/" + id + "/retry")).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("PENDING"));
        as("monitor", get(API + "/recovery/summary")).andExpect(jsonPath("$.by_status[0].status").value("PENDING"));
        as("monitor", get(API + "/retries/99999")).andExpect(status().isNotFound());
    }

    @Test void restartEndpointResumesTheSameExecutionKey() throws Exception {
        ROUTES.put("/api/v1/stock-symbols", r -> new okhttp3.mockwebserver.MockResponse().setResponseCode(500));
        long failed = launch("ingest-stock_symbols", "FULL"); awaitRun(failed);
        installDefaultRoutes();
        String body = as("executor", post(API + "/executions/" + failed + "/restart")).andExpect(status().isAccepted()).andExpect(jsonPath("$.restartedFrom").value(failed)).andReturn().getResponse().getContentAsString();
        long second = new com.fasterxml.jackson.databind.ObjectMapper().readTree(body).get("executionId").asLong();
        assertThat(awaitRun(second)).isEqualTo("COMPLETED");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_batch_job_instance", Long.class)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT status FROM finedge_retry_queue", String.class)).isEqualTo("CANCELLED");   // manual restart supersedes the automatic one
        as("executor", post(API + "/executions/" + second + "/restart")).andExpect(status().isConflict());               // a COMPLETED run is not restartable
    }

    @Test void openApiDocumentationIsServedToAuthorisedUsers() throws Exception {
        String doc = as("monitor", get("/v3/api-docs")).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
        assertThat(doc).contains("/api/v1/finedge/jobs/{jobId}/execute").contains("/api/v1/finedge/reconciliation/runs/{runId}/discrepancies");
        as(null, get("/v3/api-docs")).andExpect(status().isUnauthorized());
    }

    @Test void datasetScopeCanBeChangedByAdminsOnly_validated_andAudited() throws Exception {
        as("scheduler", put(API + "/datasets/DAILY_QUOTES/config").content("{\"symbolAllowlist\":[\"ITC\"]}")).andExpect(status().isForbidden());
        as("admin", put(API + "/datasets/DAILY_QUOTES/config").content("{\"symbolAllowlist\":[\"itc\",\"RELIANCE\",\"HDFCBANK\"]}")).andExpect(status().isOk()).andExpect(jsonPath("$.symbol_allowlist").value("ITC,RELIANCE,HDFCBANK"));
        as("admin", put(API + "/datasets/DAILY_QUOTES/config").content("{\"symbolAllowlist\":[\"x; drop table\"]}")).andExpect(status().isBadRequest());
        as("admin", put(API + "/datasets/DAILY_QUOTES/config").content("{\"dqPolicy\":\"IGNORE\"}")).andExpect(status().isBadRequest());
        as("admin", put(API + "/datasets/NOPE/config").content("{}")).andExpect(status().isNotFound());
        as("admin", put(API + "/datasets/DAILY_QUOTES/config").content("{\"symbolAllowlist\":[]}")).andExpect(status().isOk()).andExpect(jsonPath("$.symbol_allowlist").doesNotExist());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_audit_log WHERE action='DATASET_CONFIG_UPDATE'", Long.class)).isEqualTo(2);
    }

    @Test void discrepancyDrillDownAndExecutionParamsSerialiseAsPlainJson() throws Exception {
        run("ingest-stock_symbols", "FULL");
        jdbc.update("UPDATE finedge_stock_symbol SET name='tampered' WHERE symbol='ITC'");
        as("executor", post(API + "/reconciliation/execute").content("{\"datasetId\":\"STOCK_SYMBOLS\"}")).andExpect(status().isAccepted());
        idle();
        long run = jdbc.queryForObject("SELECT max(recon_run_id) FROM finedge_reconciliation_run", Long.class);
        as("monitor", get(API + "/reconciliation/runs/" + run + "/discrepancies")).andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].difference_type").value("VALUE_MISMATCH"))
                .andExpect(jsonPath("$.items[0].changed_fields[0]").value("name"));                 // TEXT[] -> JSON array
        long exec = jdbc.queryForObject("SELECT min(run_id) FROM finedge_ingestion_run", Long.class);
        as("monitor", get(API + "/executions/" + exec)).andExpect(status().isOk())
                .andExpect(jsonPath("$.params.mode").value("FULL"));                               // jsonb -> real JSON object, not {type,value}
    }
}
