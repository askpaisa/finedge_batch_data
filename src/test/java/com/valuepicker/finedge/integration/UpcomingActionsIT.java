package com.valuepicker.finedge.integration;

import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class UpcomingActionsIT extends AbstractIT {
    static final LocalDate TODAY = LocalDate.now(ZoneId.of("Asia/Kolkata"));
    final AtomicReference<Map<String, LocalDate>> actions = new AtomicReference<>();

    void serve() {   // honours from_date/to_date like the real API
        var fmt = DateTimeFormatter.ofPattern("dd-MMM-yyyy", Locale.ENGLISH);
        ROUTES.put("/api/v1/corporate-actions/all", r -> {
            var from = LocalDate.parse(r.getRequestUrl().queryParameter("from_date")); var to = LocalDate.parse(r.getRequestUrl().queryParameter("to_date"));
            return json("[" + String.join(",", actions.get().entrySet().stream().filter(e -> !e.getValue().isBefore(from) && !e.getValue().isAfter(to))
                    .map(e -> "{\"symbol\":\"" + e.getKey() + "\",\"action\":\"bonus\",\"subject\":\"Bonus issue 1:1\",\"ex_date\":\"" + e.getValue().format(fmt) + "\",\"timestamp_unix\":1}")
                    .toList()) + "]");
        });
    }

    List<String> symbols() { return jdbc.queryForList("SELECT symbol FROM finedge_corporate_action ORDER BY 1", String.class); }

    @Test void upcomingActionsAreLoaded_andDroppedWhenFineEdgeWithdrawsThem() {
        serve();
        actions.set(Map.of("PAST", TODAY.minusDays(1), "SOON", TODAY.plusDays(3), "LATER", TODAY.plusDays(45)));
        assertThat(run("ingest-corporate_actions", "INCREMENTAL")).isEqualTo("COMPLETED");
        assertThat(symbols()).containsExactly("LATER", "PAST", "SOON");
        assertThat(jdbc.queryForObject("SELECT watermark_date FROM finedge_dataset_config WHERE dataset_id='CORPORATE_ACTIONS'", LocalDate.class)).isEqualTo(TODAY);

        actions.set(Map.of("PAST", TODAY.minusDays(1), "LATER", TODAY.plusDays(45)));   // SOON withdrawn
        assertThat(run("ingest-corporate_actions", "INCREMENTAL")).isEqualTo("COMPLETED");
        assertThat(symbols()).containsExactly("LATER", "PAST");

        actions.set(Map.of());   // an empty answer removes nothing
        assertThat(run("ingest-corporate_actions", "INCREMENTAL")).isEqualTo("COMPLETED");
        assertThat(symbols()).containsExactly("LATER", "PAST");
    }
}
