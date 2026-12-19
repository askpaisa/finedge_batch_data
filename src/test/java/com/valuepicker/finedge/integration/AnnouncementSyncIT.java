package com.valuepicker.finedge.integration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.context.TestPropertySource;

import java.time.LocalDate;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** The load job copies new announcements into stock_corporate_announcement without duplicating what the other pipeline already stored. */
@TestPropertySource(properties = "finedge.sync.announcements=true")
class AnnouncementSyncIT extends AbstractIT {
    final LocalDate day = LocalDate.now().minusDays(5);

    @BeforeEach void targetTables() {
        dropTargetTables();
        jdbc.execute("CREATE TABLE stock_master(id int PRIMARY KEY, symbol text, exchange text, series text, isin text)");
        jdbc.execute("""
                CREATE TABLE stock_corporate_announcement(id serial PRIMARY KEY, announcement_date date NOT NULL, stock_id int, description text, attachment_file text,
                    attachment_text text, seq_id varchar(50), sort_date timestamp, exch_disp_time timestamp, category varchar(100), opensearch_processed char(1),
                    order_value_processed char(1), ai_summary_processed char(1), UNIQUE (stock_id, announcement_date, seq_id))""");
        jdbc.update("INSERT INTO stock_master VALUES (1,'SMECO','NSE','SM','I1'), (2,'BIGCO','NSE','EQ','I2'), (3,'500002','BSE',NULL,'I2')");
    }

    @AfterEach void dropTargetTables() {
        jdbc.execute("DROP TABLE IF EXISTS stock_corporate_announcement");
        jdbc.execute("DROP TABLE IF EXISTS stock_master");
    }

    String row(String symbol, LocalDate d, String text, String file, int ts) {
        return "{\"stock_symbol\":\"" + symbol + "\",\"nse_code\":\"" + symbol + "\",\"bse_code\":\"1\",\"category\":\"Updates\",\"description\":\"" + text
                + "\",\"announcement_date\":\"" + d + " 10:00:00\",\"timestamp_unix\":" + ts + ",\"pdf_file_link\":\"https://x/corporate/" + file + "\",\"pdf_file_link_hist\":\"\"}";
    }

    @Test void newRowsAreCopiedOnce_andWhatIsAlreadyThereIsNot() {
        // the other pipeline already stored BIGCO's filing for that day (its BSE copy: different file and wording)
        jdbc.update("INSERT INTO stock_corporate_announcement(announcement_date, stock_id, attachment_file, attachment_text, seq_id, category) VALUES (?, 3, 'https://b/x?Pname=guid.pdf', 'BSE wording of the same outcome', 'G1', 'UPDATES')", day);
        ROUTES.put("/api/v1/corp-announcements", r -> json("[" + String.join(",",
                row("SMECO", day, "SME filing that nobody else has loaded yet", "a.pdf", 100),
                row("BIGCO", day, "NSE wording of the same outcome", "nse.pdf", 200),
                row("SMECO", LocalDate.now(), "Today's filing is too fresh to copy", "today.pdf", 300)) + "]"));
        Map<String, String> window = Map.of("from", LocalDate.now().minusDays(6).toString(), "to", LocalDate.now().toString());

        assertThat(awaitRun(launch("ingest-announcements_all", "BACKFILL", window))).isEqualTo("COMPLETED");
        assertThat(jdbc.queryForList("SELECT attachment_text FROM stock_corporate_announcement WHERE seq_id LIKE 'FE-%'", String.class))
                .containsExactly("SME filing that nobody else has loaded yet");
        assertThat(jdbc.queryForMap("SELECT stock_id, description, category, opensearch_processed, order_value_processed, ai_summary_processed FROM stock_corporate_announcement WHERE seq_id LIKE 'FE-%'"))
                .containsEntry("stock_id", 1).containsEntry("description", "Updates").containsEntry("category", "Others")
                .containsEntry("opensearch_processed", "N").containsEntry("order_value_processed", "N").containsEntry("ai_summary_processed", "N");

        assertThat(awaitRun(launch("ingest-announcements_all", "BACKFILL", window))).isEqualTo("COMPLETED");   // runs again every hour
        assertThat(count("stock_corporate_announcement")).isEqualTo(2);
    }

    @Test void aSyncFailureFailsTheRun_soItIsRetried_withoutLosingTheLoadedData() {
        jdbc.execute("DROP TABLE stock_corporate_announcement");
        ROUTES.put("/api/v1/corp-announcements", r -> json("[" + row("SMECO", day, "SME filing that nobody else has loaded yet", "a.pdf", 100) + "]"));
        assertThat(awaitRun(launch("ingest-announcements_all", "BACKFILL", Map.of("from", day.toString(), "to", day.toString())))).isEqualTo("FAILED");
        assertThat(count("finedge_company_announcement")).isEqualTo(1);
        assertThat(count("finedge_retry_queue")).isEqualTo(1);
    }
}
