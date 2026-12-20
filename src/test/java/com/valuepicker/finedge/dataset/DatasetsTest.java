package com.valuepicker.finedge.dataset;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.valuepicker.finedge.exception.FinedgeExceptions.DependencyUnmetException;
import com.valuepicker.finedge.exception.FinedgeExceptions.SchemaException;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.*;

import static org.assertj.core.api.Assertions.*;

class DatasetsTest {
    static final ObjectMapper M = new ObjectMapper();
    static JsonNode j(String s) { try { return M.readTree(s); } catch (Exception e) { throw new RuntimeException(e); } }
    Dataset ds(String id) { return Datasets.all().stream().filter(d -> d.id().equals(id)).findFirst().orElseThrow(); }
    Dataset.PlanContext ctx(LocalDate from, LocalDate to, int win, Map<String, List<String>> refs) {
        return new Dataset.PlanContext() {
            public LocalDate from() { return from; } public LocalDate to() { return to; } public int windowDays() { return win; }
            public List<String> reference(String t, String c) { return refs.getOrDefault(t, List.of()); }
        };
    }

    @Test void everyDatasetEndpointExistsInTheRealOpenApiSpec() throws Exception {
        JsonNode spec = M.readTree(new java.io.File("docs/finedge-openapi.json"));
        for (Dataset d : Datasets.all()) assertThat(spec.get("paths").has(d.endpoint())).as(d.id() + " -> " + d.endpoint()).isTrue();
    }

    @Test void everyDatasetColumnExistsInItsMigrationTable() throws Exception {
        String ddl = new String(java.nio.file.Files.readAllBytes(java.nio.file.Path.of("src/main/resources/db/migration/V4__business_tables.sql"))) + new String(java.nio.file.Files.readAllBytes(java.nio.file.Path.of("src/main/resources/db/migration/V8__remaining_apis.sql"))) + java.nio.file.Files.readString(java.nio.file.Path.of("src/main/resources/db/migration/V11__rating_and_presentation_tables.sql"));
        for (Dataset d : Datasets.all()) {
            int i = ddl.indexOf("CREATE TABLE " + d.table() + " ");   // tables shared by several datasets appear once
            assertThat(i).as(d.table()).isGreaterThanOrEqualTo(0);
            String body = ddl.substring(i, ddl.indexOf("\n);", i) < 0 ? ddl.indexOf(");", i) : ddl.indexOf("\n);", i));
            for (ColumnDef c : d.columns()) assertThat(body).as(d.table() + "." + c.column()).containsPattern("\\b" + c.column() + "\\b");
        }
    }

    @Test void dateRangePlansSplitIntoWindowsWithoutGapsOrOverlap() {
        List<Partition> p = ds("CORPORATE_ACTIONS").plan(ctx(LocalDate.of(2026, 1, 1), LocalDate.of(2026, 3, 15), 30, Map.of()));
        assertThat(p).extracting(Partition::from).containsExactly(LocalDate.of(2026, 1, 1), LocalDate.of(2026, 1, 31), LocalDate.of(2026, 3, 2));
        assertThat(p.get(2).to()).isEqualTo(LocalDate.of(2026, 3, 15));
        for (int i = 1; i < p.size(); i++) assertThat(p.get(i).from()).isEqualTo(p.get(i - 1).to().plusDays(1));
    }

    @Test void corporateActionWindowsNeverExceedTheApis30DayLimit_evenIfConfiguredLarger() {
        List<Partition> p = ds("CORPORATE_ACTIONS").plan(ctx(LocalDate.of(2026, 1, 1), LocalDate.of(2026, 6, 30), 365, Map.of()));
        for (Partition x : p) assertThat(java.time.temporal.ChronoUnit.DAYS.between(x.from(), x.to())).isLessThanOrEqualTo(30);
        assertThat(p.size()).isGreaterThan(5);
    }

    @Test void allowlistRestrictsSnapshotRows_andReportsMissingSymbols() {
        var rows = new ArrayList<com.fasterxml.jackson.databind.node.ObjectNode>();
        for (String s : new String[]{"ITC", "TCS", "reliance"}) rows.add(M.createObjectNode().put("symbol", s));
        List<String> missing = new ArrayList<>();
        var kept = Datasets.applyAllowlist(ds("STOCK_SYMBOLS"), rows, List.of("ITC", "RELIANCE", "HDFCBANK"), missing::add);
        assertThat(kept).extracting(n -> n.get("symbol").asText()).containsExactly("ITC", "reliance");
        assertThat(missing).containsExactly("HDFCBANK");
        assertThat(Datasets.applyAllowlist(ds("STOCK_SYMBOLS"), rows, List.of(), missing::add)).hasSize(3);   // no allowlist = untouched
    }

    @Test void allCompanyAnnouncementsUse7DayWindowsAndNoSymbol_matchingFineEdgesLimit() {
        Dataset d = ds("ANNOUNCEMENTS_ALL");
        List<Partition> p = d.plan(ctx(LocalDate.of(2024, 11, 30), LocalDate.of(2026, 11, 30), 365, Map.of()));   // even if configured wider
        assertThat(p).allSatisfy(x -> assertThat(java.time.temporal.ChronoUnit.DAYS.between(x.from(), x.to())).isLessThanOrEqualTo(6));
        assertThat(p.get(0).from()).isEqualTo(LocalDate.of(2024, 11, 30));
        assertThat(p.get(p.size() - 1).to()).isEqualTo(LocalDate.of(2026, 11, 30));
        for (int i = 1; i < p.size(); i++) assertThat(p.get(i).from()).isEqualTo(p.get(i - 1).to().plusDays(1));   // no gaps, no overlap
        assertThat(p).hasSize(105);   // 2 years in 7-day windows
        List<Map<String, String>> queries = new ArrayList<>();
        var rows = d.fetch((path, vars, q) -> { queries.add(q); return j("[{\"stock_symbol\":\"ABC\",\"category\":\"c\",\"description\":\"d\",\"announcement_date\":\"2024-12-01 10:00:00\",\"timestamp_unix\":1733027400,\"pdf_file_link\":\"l\"}]"); }, p.get(0));
        assertThat(queries.get(0)).containsOnlyKeys("from_date", "to_date");
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).get("source").asText()).isEqualTo("ANNOUNCEMENT");
    }

    @Test void quotesPlanFansOutPerSymbolPerYear_andClipsToWindow() {
        List<Partition> p = ds("DAILY_QUOTES").plan(ctx(LocalDate.of(2025, 12, 20), LocalDate.of(2026, 1, 10), 365, Map.of("finedge_stock_symbol", List.of("ITC", "AAA"))));
        assertThat(p).extracting(Partition::key).containsExactly("AAA:2025", "AAA:2026", "ITC:2025", "ITC:2026");
        assertThat(p.get(0).from()).isEqualTo(LocalDate.of(2025, 12, 20));
        assertThat(p.get(1).to()).isEqualTo(LocalDate.of(2026, 1, 10));
    }

    @Test void dependentDatasetRefusesToPlanWithoutReferenceData() {
        assertThatThrownBy(() -> ds("DAILY_QUOTES").plan(ctx(LocalDate.now(), LocalDate.now(), 30, Map.of()))).isInstanceOf(DependencyUnmetException.class);
        assertThatThrownBy(() -> ds("INDEX_PRICES").plan(ctx(LocalDate.now(), LocalDate.now(), 30, Map.of()))).isInstanceOf(DependencyUnmetException.class);
    }

    @Test void quotesFetchUsesYearParamsKeysFromScopeAndFiltersToWindow() {
        Partition p = new Partition("ITC:2026", Map.of("symbol", "ITC"), LocalDate.of(2026, 2, 1), LocalDate.of(2026, 2, 28));
        List<Map<String, String>> seen = new ArrayList<>();
        var rows = ds("DAILY_QUOTES").fetch((path, vars, q) -> { seen.add(q); assertThat(vars).containsEntry("symbol", "ITC");
            return j("{\"symbol\":\"WRONG\",\"ticker\":\"500875\",\"price\":[{\"quotes_date\":\"2026-01-30\",\"close\":1},{\"quotes_date\":\"2026-02-10\",\"close\":2},{\"quotes_date\":\"2026-03-01\",\"close\":3}]}"); }, p);
        assertThat(seen.get(0)).containsEntry("from", "2026").containsEntry("to", "2026");
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).get("symbol").asText()).isEqualTo("ITC");   // request scope is authoritative, not the payload
    }

    @Test void indexesWithoutDataAnswerNullRows_whichMeansEmpty_notASchemaError() {
        Partition p = new Partition("X:2026", Map.of("index_symbol", "X"), LocalDate.of(2026, 10, 1), LocalDate.of(2026, 11, 1));
        assertThat(ds("INDEX_PRICES").fetch((a, b, c) -> j("{\"index_symbol\":\"X\",\"rows\":null}"), p)).isEmpty();
        assertThat(ds("INDEX_VALUATION").fetch((a, b, c) -> j("{\"index_symbol\":\"X\",\"rows\":null}"), p)).isEmpty();
        assertThatThrownBy(() -> ds("INDEX_VALUATION").fetch((a, b, c) -> j("{\"index_symbol\":\"X\"}"), p)).isInstanceOf(SchemaException.class);   // missing field is still wrong
    }

    @Test void priceReturnsSkipIndexesWithNoReturnData() {
        var rows = ds("INDEX_PRICE_RETURNS").fetch((a, b, c) -> j("[{\"index_symbol\":\"A\",\"index_name\":\"n\",\"dates\":null},{\"index_symbol\":\"B\",\"index_name\":\"n\",\"1M\":1.5,\"dates\":{\"last_date\":\"2026-11-06\"}}]"), new Partition("ALL", Map.of(), null, null));
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).get("as_of_date").asText()).isEqualTo("2026-11-06");
    }

    @Test void currentOwnershipNeverStoresTheUnstableTopLevelQuarter() {
        Dataset d = ds("SH_OWNERSHIP_CURRENT");
        Partition p = new Partition("ITC|-", Map.of("symbol", "ITC", "dataset_id", "SH_OWNERSHIP_CURRENT", "variant", "-"), null, null);
        String a = "{\"symbol\":\"ITC\",\"quarter\":\"Mar 2019\",\"ownerships\":[{\"sh_index\":\"SH1\",\"shareholder_name\":\"A\",\"paidUpEquityShares\":5}]}";
        String b = a.replace("Mar 2019", "Jun 2018");
        var ra = d.fetch((x, y, z) -> j(a), p); var rb = d.fetch((x, y, z) -> j(b), p);
        assertThat(Normalizer.toRow(d.columns(), ra.get(0)).hash()).isEqualTo(Normalizer.toRow(d.columns(), rb.get(0)).hash());
        assertThat(ra.get(0).get("payload").has("quarter")).isFalse();
    }

    @Test void unexpectedResponseShapeIsASchemaError() {
        Partition all = new Partition("ALL", Map.of(), null, null);
        assertThatThrownBy(() -> ds("STOCK_SYMBOLS").fetch((a, b, c) -> j("{\"oops\":1}"), all)).isInstanceOf(SchemaException.class);
        assertThatThrownBy(() -> ds("STOCK_SYMBOLS").fetch((a, b, c) -> j("[1,2]"), all)).isInstanceOf(SchemaException.class);
        Partition q = new Partition("ITC:2026", Map.of("symbol", "ITC"), null, null);
        assertThatThrownBy(() -> ds("DAILY_QUOTES").fetch((a, b, c) -> j("[]"), q)).isInstanceOf(SchemaException.class);
    }

    @Test void dependencyCyclesAreDetected() {
        Map<String, Dataset> m = new LinkedHashMap<>();
        m.put("A", stub("A", List.of("B"))); m.put("B", stub("B", List.of("A")));
        assertThatThrownBy(() -> DatasetRegistry.detectCycles(m)).isInstanceOf(IllegalStateException.class).hasMessageContaining("cycle");
        Map<String, Dataset> bad = Map.of("A", stub("A", List.of("Z")));
        assertThatThrownBy(() -> DatasetRegistry.detectCycles(bad)).hasMessageContaining("Unknown dependency");
        assertThatCode(DatasetRegistry::new).doesNotThrowAnyException();
    }

    private Dataset stub(String id, List<String> deps) {
        Dataset base = ds("STOCK_SYMBOLS");
        return new Dataset() {
            public String id() { return id; } public String table() { return base.table(); } public String endpoint() { return base.endpoint(); }
            public List<ColumnDef> columns() { return base.columns(); } public List<String> dependsOn() { return deps; }
            public String dateColumn() { return null; } public boolean dateRanged() { return false; }
            public List<Partition> plan(PlanContext c) { return List.of(); } public List<com.fasterxml.jackson.databind.node.ObjectNode> fetch(ApiFetcher a, Partition p) { return List.of(); }
        };
    }
}
