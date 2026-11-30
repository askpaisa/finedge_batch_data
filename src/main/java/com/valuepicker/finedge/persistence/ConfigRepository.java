package com.valuepicker.finedge.persistence;

import com.valuepicker.finedge.client.RetrySettings;
import com.valuepicker.finedge.exception.FinedgeExceptions.NotFoundResourceException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.Duration;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

@Repository
public class ConfigRepository {
    private final JdbcTemplate jdbc;
    public ConfigRepository(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    public DatasetSettings dataset(String datasetId) {
        List<DatasetSettings> l = jdbc.query("""
                SELECT d.*, p.api_max_attempts, p.api_initial_delay_seconds, p.api_backoff_multiplier, p.api_max_delay_seconds,
                       p.step_retry_limit, p.recovery_max_attempts, p.recovery_delays_minutes
                  FROM finedge_dataset_config d JOIN finedge_retry_policy p ON p.policy_id = d.retry_policy_id WHERE d.dataset_id = ?""",
                (rs, i) -> new DatasetSettings(rs.getString("dataset_id"), rs.getBoolean("enabled"),
                        rs.getObject("history_start_date", LocalDate.class), rs.getObject("watermark_date", LocalDate.class),
                        rs.getInt("lookback_days"), rs.getInt("window_days"), rs.getInt("chunk_size"),
                        Duration.ofSeconds(rs.getInt("api_timeout_seconds")), rs.getInt("db_timeout_seconds"), rs.getInt("stale_after_hours"),
                        rs.getString("dq_policy"),
                        new RetrySettings(rs.getInt("api_max_attempts"), rs.getInt("api_initial_delay_seconds") * 1000L,
                                rs.getDouble("api_backoff_multiplier"), rs.getInt("api_max_delay_seconds") * 1000L),
                        rs.getInt("step_retry_limit"), rs.getInt("recovery_max_attempts"), parseDelays(rs.getString("recovery_delays_minutes")), parseList(rs.getString("symbol_allowlist"))),
                datasetId);
        if (l.isEmpty()) throw new NotFoundResourceException("Unknown dataset " + datasetId);
        return l.get(0);
    }

    public static List<Integer> parseDelays(String csv) {
        return Arrays.stream(csv.split(",")).map(String::trim).filter(s -> !s.isEmpty()).map(Integer::parseInt).toList();
    }

    public static List<String> parseList(String csv) {
        return csv == null ? List.of() : Arrays.stream(csv.split(",")).map(String::trim).filter(s -> !s.isEmpty()).map(s -> s.toUpperCase(java.util.Locale.ROOT)).toList();
    }

    /** Reference values for partition fan-out, restricted to the dataset's symbol allowlist when it has one. */
    public List<String> reference(String table, String column, List<String> allowlist) {
        List<String> all = reference(table, column);
        if (allowlist == null || allowlist.isEmpty() || !column.equals("symbol")) return all;
        return all.stream().filter(v -> allowlist.contains(v.toUpperCase(java.util.Locale.ROOT))).toList();
    }

    public Map<String, Object> job(String jobId) {
        List<Map<String, Object>> l = jdbc.queryForList("SELECT * FROM finedge_job_config WHERE job_id = ?", jobId);
        if (l.isEmpty()) throw new NotFoundResourceException("Unknown job " + jobId);
        return l.get(0);
    }

    public List<String> prerequisites(String datasetId) {
        return jdbc.queryForList("SELECT depends_on_dataset_id FROM finedge_job_dependency WHERE dataset_id = ?", String.class, datasetId);
    }

    public boolean hasSucceeded(String datasetId) {
        return Boolean.TRUE.equals(jdbc.queryForObject("SELECT last_success_at IS NOT NULL FROM finedge_dataset_config WHERE dataset_id = ?", Boolean.class, datasetId));
    }

    public List<String> reference(String table, String column) {
        if (!table.matches("finedge_[a-z_]+") || !column.matches("[a-z_]+")) throw new IllegalArgumentException("bad reference");
        return jdbc.queryForList("SELECT DISTINCT " + column + " FROM " + table + " WHERE " + column + " IS NOT NULL", String.class);
    }
}
