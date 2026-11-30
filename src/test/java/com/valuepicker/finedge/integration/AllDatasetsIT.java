package com.valuepicker.finedge.integration;

import com.valuepicker.finedge.dataset.Dataset;
import com.valuepicker.finedge.dataset.Datasets;
import com.valuepicker.finedge.exception.FinedgeExceptions.BadRequestException;
import com.valuepicker.finedge.reconciliation.ReconciliationService;
import okhttp3.mockwebserver.MockResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.LocalDate;
import java.util.*;

import static org.assertj.core.api.Assertions.*;

/**
 * Every one of the 45 datasets (8 original + the remaining 37 operations) is ingested through the real pipeline from a mock FineEdge built from the
 * response shapes observed live, then reconciled against that same source. Each must load rows, and reconcile with zero discrepancies.
 */
class AllDatasetsIT extends AbstractIT {
    @Autowired ReconciliationService reconciliation;
    static final Map<String, String> Y2025 = Map.of("from", "2025-01-01", "to", "2025-12-31");
    static final LocalDate F = LocalDate.of(2025, 1, 1), T = LocalDate.of(2025, 12, 31);

    @Override protected void installDefaultRoutes() {
        super.installDefaultRoutes();
        java.util.function.Function<okhttp3.mockwebserver.RecordedRequest, String> sym = r -> r.getRequestUrl().pathSegments().get(r.getRequestUrl().pathSegments().size() - 1);
        ROUTES.put("/api/v1/company-profile/", r -> json("{\"symbol\":\"" + sym.apply(r) + "\",\"name\":\"N\",\"nse_code\":\"" + sym.apply(r) + "\",\"bse_code\":\"1\",\"sector\":\"Sec A\",\"macro_sector\":\"Macro\",\"industry\":\"Ind\",\"sub_industry\":\"Sub\",\"market_cap\":1234.5,\"website\":\"w\",\"description\":\"d\"}"));
        ROUTES.put("/api/v1/dividend/", r -> json("{\"symbol\":\"" + sym.apply(r) + "\",\"dividend\":[{\"date\":\"04-Jun-2025\",\"subject\":\"Final Dividend - Rs. - 7.5\",\"dividend_type\":\"final dividend\",\"amount\":7.5,\"adj_amount\":7.5},{\"date\":\"04-Feb-2025\",\"subject\":\"Interim\",\"dividend_type\":\"interim dividend\",\"amount\":6,\"adj_amount\":6.25}]}"));
        ROUTES.put("/api/v1/company-reports/", r -> json("{\"symbol\":\"" + sym.apply(r) + "\",\"reports\":[{\"period\":\"Annual\",\"year\":2025,\"to_date\":\"2025-03-31\",\"bse_url\":\"b\",\"nse_url\":\"n\"}]}"));
        ROUTES.put("/api/v1/financials/", r -> json("{\"symbol\":\"S\",\"financials\":[{\"period_end\":20250331,\"year\":2025,\"revenue\":100.50,\"eps\":1.25,\"nested\":{\"b\":2,\"a\":1}},{\"period_end\":20241231,\"year\":2024,\"revenue\":90}]}"));
        ROUTES.put("/api/v1/basic-financials/", r -> json("{\"symbol\":\"S\",\"ratios\":[{\"header\":\"TTM\",\"year\":2025,\"ebit\":10},{\"header\":\"Mar 2025\",\"year\":2025,\"ebit\":9.5,\"dividendPayout\":null}]}"));
        ROUTES.put("/api/v1/financial-metrics/", r -> json("{\"symbol\":\"S\",\"ratio_type\":\"Growth\",\"financial_metrics\":{\"EBITDAGrowth3years\":1.5,\"assetGrowth3years\":2}}"));
        ROUTES.put("/api/v1/ratios/", r -> json("{\"symbol\":\"S\",\"ratios\":[{\"header\":\"TTM\",\"year\":2025,\"roe\":12.5}]}"));
        ROUTES.put("/api/v1/annual-price-ratios/", r -> json("{\"symbol\":\"S\",\"price_ratios\":[{\"header\":\"TTM\",\"year\":2025,\"pe\":19.7,\"pb\":5.2}]}"));
        ROUTES.put("/api/v1/segment-revenue/", r -> json("{\"symbol\":\"S\",\"segment_revenues\":[{\"header\":\"Sep 2025\",\"data\":{\"x\":1},\"segments\":[{\"name\":\"FMCG\",\"data\":{\"segmentRevenue\":155361300000}}]}]}"));
        ROUTES.put("/api/v1/notes/", r -> json("{\"symbol\":\"S\",\"notes\":[{\"period_end\":20250930,\"FinancialResults\":\"<table/>\",\"Segments\":\"seg\"}]}"));
        String sh = "/api/v1/shareholdings/";
        ROUTES.put(sh + "pattern/", r -> json("{\"stock_symbol\":\"S\",\"company_name\":\"c\",\"status\":\"Success\",\"columns\":[\"Jun 2025\"],\"rows\":[{\"catagory\":\"x\",\"name\":\"n\",\"data\":{\"Jun 2025\":1.5},\"shareholders\":[]}]}"));
        ROUTES.put(sh + "summary/", r -> json("{\"symbol\":\"S\",\"period\":\"quarterly\",\"summary\":[{\"header\":\"Sep 2025\",\"totalShares\":12052867000}]}"));
        ROUTES.put(sh + "distribution/", r -> json("{\"symbol\":\"S\",\"period\":\"quarterly\",\"distributions\":[{\"date_header\":\"Jun 2025\",\"distributions\":[{\"group\":\"g\",\"data\":{\"a\":1}}]}]}"));
        ROUTES.put(sh + "ownership-current/", r -> json("{\"symbol\":\"S\",\"quarter\":\"Sep 2025\",\"ownerships\":[{\"sh_index\":\"SH1\",\"shareholder_name\":\"A\",\"paidUpEquityShares\":5},{\"sh_index\":\"SH2\",\"shareholder_name\":\"B\",\"paidUpEquityShares\":6}]}"));
        ROUTES.put(sh + "ownership-history/", r -> json("{\"symbol\":\"S\",\"period\":\"quarterly\",\"ownership_history\":[{\"header\":\"Sep 2025\",\"data\":[{\"x\":1},{\"x\":2}]}]}"));
        ROUTES.put(sh + "beneficial-owners/", r -> json("{\"symbol\":\"S\",\"period\":\"quarterly\",\"beneficial_owners\":[{\"header\":\"Sep 2025\",\"beneficial_owners\":[{\"registeredOwnerName\":\"n\",\"sBOExerciseByVotingRights\":0.002}]}]}"));
        ROUTES.put(sh + "declaration/", r -> json("{\"symbol\":\"S\",\"period\":\"quarterly\",\"declaration\":[{\"header\":\"Sep 2025\",\"issuedPartlyPaidShares\":false}]}"));
        ROUTES.put("/api/v1/corporate-actions/", r -> { String a = r.getRequestUrl().pathSegments().get(3);
            return json("{\"symbol\":\"S\",\"" + a + "\":[{\"action\":\"" + a + " 1:1\",\"date\":\"28-Oct-2024\"}]}"); });
        ROUTES.put("/api/v1/peers/", r -> json("{\"peers\":[\"AAA\",\"BBB\"]}"));
        ROUTES.put("/api/v1/daily-quotes/", r -> { String y = r.getRequestUrl().queryParameter("from");
            return json("{\"symbol\":\"S\",\"price\":[{\"quote_date\":\"" + y + "-11-02\",\"open_price\":100.5,\"close_price\":101,\"high_price\":102,\"low_price\":99.25,\"volume\":1000},{\"quote_date\":\"" + y + "-11-03\",\"open_price\":101,\"close_price\":100.125,\"high_price\":101,\"low_price\":100,\"volume\":2000}]}"); });
        ROUTES.put("/api/v1/daily-price-ratios/", r -> { String y = r.getRequestUrl().queryParameter("from");
            return json("{\"symbol\":\"S\",\"price_ratios\":[{\"quote_date\":\"" + y + "-11-02\",\"pe\":19.79,\"pb\":5.21,\"ptb\":5.44,\"ps\":3.56,\"pfcf\":52.02}]}"); });
        ROUTES.put("/api/v1/quote", r -> { String s = r.getRequestUrl().queryParameter("symbol");
            return json("{\"" + s + "\":{\"change\":\"1.56%\",\"current_price\":283,\"high52\":413.1,\"high_price\":283,\"low52\":252.8,\"low_price\":275.9,\"market_cap\":354613.63,\"open_price\":277,\"shares\":12245059584,\"tradetime\":\"2025-11-06T15:59:58Z\",\"volume\":839152}}"); });
        ROUTES.put("/api/v2/quote", ROUTES.get("/api/v1/quote"));
        for (String p : new String[]{"corp-announcements", "credit-ratings", "investor-call-transcripts", "investor-presentations"})
            ROUTES.put("/api/v1/" + p, r -> { String s = r.getRequestUrl().queryParameter("symbol");
                return json("[{\"stock_symbol\":\"" + s + "\",\"nse_code\":\"" + s + "\",\"bse_code\":\"1\",\"category\":\"Cat\",\"description\":\"d " + p + "\",\"announcement_date\":\"2025-06-10 12:00:00\",\"timestamp_unix\":1749556800,\"pdf_file_link\":\"l\",\"pdf_file_link_hist\":\"\"}]"); });
        ROUTES.put("/api/v1/index/valuation/historical", r -> json("{\"index_symbol\":\"NIF50\",\"rows\":[{\"quote_date\":\"" + r.getRequestUrl().queryParameter("from_date") + "\",\"timestamp\":20250101,\"pe\":19.71,\"pb\":2.92,\"div_yield\":1.46}]}"));
        ROUTES.put("/api/v1/index/price-returns", r -> json("[{\"index_symbol\":\"NIF50\",\"index_name\":\"Nifty 50\",\"1M\":6.84,\"3M\":-6.15,\"6M\":3.38,\"1Y\":2.54,\"3Y\":11.03,\"5Y\":7.01,\"7Y\":13.96,\"10Y\":17.2,\"dates\":{\"1M\":\"2025-10-07\",\"last_date\":\"2025-11-06\"}}]"));
        ROUTES.put("/api/v1/index/market-price/daily-feed", r -> json("[{\"index_symbol\":\"NIF50\",\"index_name\":\"Nifty 50\",\"quote_date\":\"2025-11-06\",\"open_price\":60115.6,\"high_price\":61842.59,\"low_price\":59412.95,\"close_price\":61766.31,\"points_change\":1082.28,\"change_pct\":1.78,\"turnover\":265.5,\"market_cap\":1056685.53,\"pe\":null,\"pb\":null,\"div_yield\":null,\"volume\":3700000}]"));
        ROUTES.put("/api/v1/stock-search", r -> json("{\"symbols\":[\"ITC\",\"OTHER\"]}"));
        ROUTES.put("/api/v1/ipo-calendar", r -> json("{\"data\":[{\"symbol\":\"CMPDI\",\"company_name\":\"C\",\"start_date\":\"20-Mar-2025\",\"end_date\":\"24-Mar-2025\",\"exchange\":[\"NSE\",\"BSE\"],\"ipo_status\":\"Live\",\"issue_size\":\"7,97,89,500\",\"price_range\":\"Rs.163 to Rs.172\",\"security_type\":\"Equity\",\"subscription\":\"0.043\",\"current_bids\":\"33,98,960\"}]}"));
        ROUTES.put("/api/v1/results-calendar", r -> json("[{\"company_name\":\"ITC Ltd\",\"expected_result_date\":\"2025-08-16\",\"symbol\":\"ITC\"}]"));
        ROUTES.put("/api/v1/refreshed-stocks", r -> json("[{\"symbol\":\"ITC\",\"profit-loss\":{\"last_updated_unix\":1769466233},\"balance-sheet\":{\"last_updated_unix\":1769466233}},{\"symbol\":\"OTHER\",\"quarterly\":{\"last_updated_unix\":1769466234}}]"));
        ROUTES.put("/api/v1/commodity-list", r -> json("[{\"code\":1301120000,\"name\":\"Manufacture of Tea & Coffee products\",\"weight\":0.37}]"));
        ROUTES.put("/api/v1/commodity-price/", r -> json("[{\"date_header\":\"Apr-2024\",\"timestamp\":202400430,\"value\":195.9}]"));
        ROUTES.put("/api/v1/commodity-pct-change/", r -> json("{\"code\":1301120000,\"name\":\"Tea\",\"pct_changes\":[{\"index\":\"1 month\",\"change_pct\":\"1.57%\"},{\"index\":\"3 months\",\"change_pct\":\"2%\"}]}"));
    }

    boolean ranged(Dataset d) { return d.dateRanged(); }

    @Test void everyDatasetIngestsAndReconcilesCleanlyThroughTheRealPipeline() {
        loadReferenceData();
        List<String> order = new ArrayList<>();
        Set<String> original = Set.of("STOCK_SYMBOLS", "HOLIDAYS", "INDEX_MASTER", "CORPORATE_ACTIONS", "SYMBOL_CHANGES", "NAME_CHANGES", "DAILY_QUOTES", "INDEX_PRICES");   // covered by IngestionIT/ReconciliationIT
        for (Dataset d : Datasets.all()) if (!original.contains(d.id())) order.add(d.id());
        assertThat(order).hasSize(38);   // the 37 remaining operations + ANNOUNCEMENTS_ALL
        // prerequisites first
        order.remove("COMPANY_PROFILE"); order.add(0, "COMPANY_PROFILE"); order.remove("COMMODITY_LIST"); order.add(1, "COMMODITY_LIST");
        for (String id : order) {
            Dataset d = Datasets.byId(id); String job = "ingest-" + id.toLowerCase();
            Map<String, String> extra = ranged(d) ? Y2025 : Map.of();
            String mode = ranged(d) ? "BACKFILL" : "FULL";
            assertThat(awaitRun(launch(job, mode, extra))).as("ingest " + id).isEqualTo("COMPLETED");
            Long rows = jdbc.queryForObject(d.table().equals("finedge_company_document") ? "SELECT count(*) FROM finedge_company_document WHERE dataset_id='" + id + "'" : "SELECT count(*) FROM " + d.table(), Long.class);
            assertThat(rows).as(id + " rows").isGreaterThan(0);
            assertThat(jdbc.queryForObject("SELECT records_rejected FROM finedge_ingestion_run WHERE job_id=? ORDER BY run_id DESC LIMIT 1", Long.class, job)).as(id + " rejected").isZero();
        }
        // a second load is a no-op everywhere (idempotent upsert)
        for (String id : order) {
            Dataset d = Datasets.byId(id); if (id.startsWith("LIVE_QUOTE")) continue;
            Map<String, String> extra = ranged(d) ? Y2025 : Map.of();
            assertThat(awaitRun(launch("ingest-" + id.toLowerCase(), ranged(d) ? "BACKFILL" : "FULL", extra))).isEqualTo("COMPLETED");
            assertThat(jdbc.queryForObject("SELECT records_changed FROM finedge_ingestion_run WHERE job_id=? ORDER BY run_id DESC LIMIT 1", Long.class, "ingest-" + id.toLowerCase())).as(id + " second run changed rows").isZero();
        }
        for (String id : order) {
            Dataset d = Datasets.byId(id);
            if (!d.reconcilable()) { assertThatThrownBy(() -> reconciliation.execute(id, F, T, null, null, null)).isInstanceOf(BadRequestException.class); continue; }
            var r = reconciliation.execute(id, F, T, null, null, null);
            awaitRun(r.runId());
            var run = jdbc.queryForMap("SELECT * FROM finedge_reconciliation_run WHERE run_key=?", r.runKey());
            assertThat(run).as("reconcile " + id).containsEntry("status", "COMPLETED").containsEntry("missing", 0L).containsEntry("changed", 0L).containsEntry("extra", 0L).containsEntry("unresolved", 0L);
            assertThat((Long) run.get("matched")).as(id + " matched").isGreaterThan(0L);
        }
    }

    @Test void deepDocumentsKeepTheirContentExactly_includingNestedAndNumbers() {
        loadReferenceData();
        assertThat(run("ingest-financials", "FULL")).isEqualTo("COMPLETED");
        String payload = jdbc.queryForObject("SELECT payload::text FROM finedge_company_document WHERE dataset_id='FINANCIALS' AND symbol='ITC' AND variant='s|pl|quarterly' AND doc_key='20250331'", String.class);
        assertThat(payload).contains("\"revenue\": 100.5").contains("\"a\": 1");
        // 24 valid statement variants per symbol; the combinations FineEdge rejects (pl+ytd, bs+ttm, cf+ttm) are never requested
        assertThat(jdbc.queryForObject("SELECT count(DISTINCT variant) FROM finedge_company_document WHERE dataset_id='FINANCIALS' AND symbol='ITC'", Long.class)).isEqualTo(24);
        assertThat(jdbc.queryForList("SELECT DISTINCT variant FROM finedge_company_document WHERE dataset_id='FINANCIALS'", String.class)).noneMatch(v -> v.endsWith("pl|ytd") || v.endsWith("bs|ttm") || v.endsWith("cf|ttm"));
    }

    @Test void tamperedDocumentIsDetectedAndRepaired() {
        loadReferenceData();
        assertThat(run("ingest-ratios", "FULL")).isEqualTo("COMPLETED");
        jdbc.update("UPDATE finedge_company_document SET payload = jsonb_set(payload, '{roe}', '99') WHERE dataset_id='RATIOS' AND symbol='ITC' AND variant='s|pr'");
        jdbc.update("UPDATE finedge_reconciliation_config SET repair_mode='AUTO_REPAIR_SAFE', auto_repair_max_ratio=1 WHERE dataset_id='RATIOS'");
        var r = reconciliation.execute("RATIOS", F, T, null, null, null); awaitRun(r.runId());
        var run = jdbc.queryForMap("SELECT * FROM finedge_reconciliation_run WHERE run_key=?", r.runKey());
        assertThat(run).containsEntry("changed", 1L).containsEntry("repaired", 1L).containsEntry("unresolved", 0L);
        assertThat(jdbc.queryForObject("SELECT payload->>'roe' FROM finedge_company_document WHERE dataset_id='RATIOS' AND symbol='ITC' AND variant='s|pr'", String.class)).isEqualTo("12.5");
    }

    @Test void endpointsTheKeyIsNotLicensedForFailCleanlyAsNotEntitled() {
        loadReferenceData();
        ROUTES.put("/api/v1/refreshed-stocks", r -> new MockResponse().setResponseCode(401).setBody("ER013 - user not authorized to view this content"));
        ROUTES.put("/api/v1/commodity-list", r -> new MockResponse().setResponseCode(401).setBody("ER017 - user not premium"));
        assertThat(run("ingest-data_refresh", "FULL")).isEqualTo("FAILED");
        assertThat(run("ingest-commodity_list", "FULL")).isEqualTo("FAILED");
        assertThat(jdbc.queryForList("SELECT error_summary FROM finedge_ingestion_run WHERE status='FAILED'", String.class)).allSatisfy(e -> assertThat(e).contains("not entitled"));
        assertThat(count("finedge_retry_queue")).isZero();   // permanent: not retried
        assertThat(jdbc.queryForObject("SELECT count(*) FROM finedge_alert_event WHERE alert_type='AUTHENTICATION_FAILURE'", Long.class)).isZero();
    }
}
