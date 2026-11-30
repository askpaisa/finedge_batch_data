package com.valuepicker.finedge.persistence;

import com.fasterxml.jackson.databind.JsonNode;
import com.valuepicker.finedge.client.FinedgeClient.CallInfo;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.TreeMap;

/** Writes diagnostics in independent transactions (they must survive a rolled-back chunk). Never stores the API token. */
@Component
public class ErrorRecorder {
    private final JdbcTemplate jdbc; private final Tx tx;
    public ErrorRecorder(JdbcTemplate jdbc, Tx tx) { this.jdbc = jdbc; this.tx = tx; }

    public void apiCall(CallInfo i) {
        String params = i.call().query() == null ? null : new TreeMap<>(i.call().query()).toString();
        tx.requiresNew(() -> jdbc.update("""
                INSERT INTO finedge_api_request_log (run_id, dataset_id, endpoint, params_redacted, attempt, http_status, duration_ms, outcome, error_class, error_message)
                VALUES (?,?,?,?,?,?,?,?,?,?)""", i.call().runId(), i.call().datasetId(), i.call().pathTemplate() +
                (i.call().pathVars() == null || i.call().pathVars().isEmpty() ? "" : " " + i.call().pathVars()), params, i.attempt(), i.status(),
                i.durationMs(), i.outcome(), i.errorClass(), i.errorMessage()));
    }

    public void error(Long runId, String datasetId, String partitionKey, String phase, Throwable t) {
        tx.requiresNew(() -> jdbc.update("INSERT INTO finedge_ingestion_error (run_id, dataset_id, partition_key, phase, error_class, message) VALUES (?,?,?,?,?,?)",
                runId, datasetId, partitionKey, phase, t.getClass().getName(), sanitize(t.getMessage())));
    }

    public void qualityIssue(Long runId, String datasetId, String partitionKey, String businessKey, String rule, String severity, String message, JsonNode payload) {
        tx.requiresNew(() -> {
            jdbc.update("INSERT INTO finedge_data_quality_issue (run_id, dataset_id, partition_key, business_key, rule, severity, message) VALUES (?,?,?,?,?,?,?)",
                    runId, datasetId, partitionKey, businessKey, rule, severity, sanitize(message));
            if (payload != null)
                jdbc.update("INSERT INTO finedge_raw_payload (run_id, dataset_id, business_key, reason, payload) VALUES (?,?,?,?,?::jsonb)",
                        runId, datasetId, businessKey, rule, payload.toString());
        });
    }

    public static String sanitize(String s) {
        if (s == null) return null;
        String t = s.replaceAll("(?i)(token|password|apikey|api_key)=[^&\\s]+", "$1=***");
        return t.substring(0, Math.min(t.length(), 2000));
    }
}
