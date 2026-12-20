package com.valuepicker.finedge.integration;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class SeparateAnnouncementTablesIT extends AbstractIT {
    @Test void ratingsAndPresentationsLoadIntoTheirOwnTables() {
        for (String path : new String[]{"/api/v1/credit-ratings", "/api/v1/investor-presentations"})
            ROUTES.put(path, r -> json("[{\"stock_symbol\":\"ABC\",\"nse_code\":\"ABC\",\"timestamp_unix\":1750000000,\"category\":\"c\",\"description\":\"d\",\"announcement_date\":\"2025-06-15\",\"pdf_file_link\":\"x.pdf\"}]"));
        for (String job : new String[]{"ingest-credit_ratings", "ingest-investor_presentations"})
            assertThat(awaitRun(launch(job, "BACKFILL", java.util.Map.of("from", "2025-06-15", "to", "2025-06-15")))).isEqualTo("COMPLETED");
        assertThat(count("finedge_credit_rating")).isPositive();
        assertThat(count("finedge_investor_presentation")).isPositive();
        assertThat(count("finedge_company_announcement")).isZero();
    }
}
