package com.valuepicker.finedge.monitoring;

import com.valuepicker.finedge.config.FinedgeProperties;
import com.valuepicker.finedge.persistence.Tx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

/**
 * Alert abstraction: always a structured log line (logger "finedge.alert"); optionally an https webhook configured via
 * FINEDGE_ALERT_WEBHOOK_URL. Deduplicated per alertKey with a cooldown to avoid storms.
 */
@Service
public class AlertService {
    private static final Logger alertLog = LoggerFactory.getLogger("finedge.alert");
    private static final Logger log = LoggerFactory.getLogger(AlertService.class);
    public enum Type { PERMANENT_JOB_FAILURE, RETRY_LIMIT_EXCEEDED, MISSED_EXECUTION, STALE_DATASET, RECONCILIATION_FAILURE, HIGH_DISCREPANCY_COUNT,
        AUTO_REPAIR_FAILURE, AUTHENTICATION_FAILURE, SOURCE_API_OUTAGE, INVALID_SOURCE_SCHEMA, POD_LOSS_RECOVERY, DEPENDENCY_UNMET }

    private final JdbcTemplate jdbc; private final Tx tx; private final FinedgeProperties props;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    public AlertService(JdbcTemplate jdbc, Tx tx, FinedgeProperties props) { this.jdbc = jdbc; this.tx = tx; this.props = props; }

    public void raise(Type type, String key, String severity, String message) {
        String alertKey = type + ":" + key;
        long cooldownSec = props.getAlerts().getCooldown().toSeconds();
        boolean send = Boolean.TRUE.equals(tx.requiresNew(() -> jdbc.queryForObject("""
                WITH up AS (
                  INSERT INTO finedge_alert_event (alert_key, alert_type, severity, last_message, last_sent_at)
                  VALUES (?,?,?,?, now())
                  ON CONFLICT (alert_key) DO UPDATE SET occurrences = finedge_alert_event.occurrences + 1, last_message = EXCLUDED.last_message,
                      severity = EXCLUDED.severity, resolved_at = NULL,
                      last_sent_at = CASE WHEN finedge_alert_event.resolved_at IS NOT NULL OR finedge_alert_event.last_sent_at IS NULL
                                           OR finedge_alert_event.last_sent_at < now() - make_interval(secs => ?) THEN now() ELSE finedge_alert_event.last_sent_at END
                  RETURNING (xmax = 0) AS inserted, last_sent_at >= now() - interval '5 seconds' AS sent_now)
                SELECT sent_now FROM up""", Boolean.class, alertKey, type.name(), severity, truncate(message), (double) cooldownSec)));
        if (!send) return;   // suppressed by cooldown
        alertLog.error("ALERT type={} key={} severity={} message={}", type, key, severity, message);
        String url = props.getAlerts().getWebhookUrl();
        if (url != null && url.startsWith("https://")) {
            try {
                String body = "{\"type\":\"" + type + "\",\"key\":\"" + esc(key) + "\",\"severity\":\"" + severity + "\",\"message\":\"" + esc(message) + "\"}";
                http.sendAsync(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(10)).header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.discarding());
            } catch (Exception e) { log.warn("alert webhook failed: {}", e.toString()); }
        }
    }

    public void resolve(Type type, String key) {
        tx.requiresNew(() -> jdbc.update("UPDATE finedge_alert_event SET resolved_at = now() WHERE alert_key = ? AND resolved_at IS NULL", type + ":" + key));
    }

    public java.util.List<Map<String, Object>> open() {
        return jdbc.queryForList("SELECT * FROM finedge_alert_event WHERE resolved_at IS NULL ORDER BY last_sent_at DESC");
    }

    private static String truncate(String s) { return s == null ? null : s.substring(0, Math.min(s.length(), 1000)); }
    private static String esc(String s) { return s == null ? "" : s.replace("\\", "\\\\").replace("\"", "'").replace("\n", " "); }
}
