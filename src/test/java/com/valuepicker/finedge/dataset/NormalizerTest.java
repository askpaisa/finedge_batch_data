package com.valuepicker.finedge.dataset;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;

import static org.assertj.core.api.Assertions.*;

class NormalizerTest {
    static final ObjectMapper M = new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    static JsonNode j(String s) { try { return M.readTree(s); } catch (Exception e) { throw new RuntimeException(e); } }
    final Dataset quotes = Datasets.all().stream().filter(d -> d.id().equals("DAILY_QUOTES")).findFirst().orElseThrow();
    final Dataset corp = Datasets.all().stream().filter(d -> d.id().equals("CORPORATE_ACTIONS")).findFirst().orElseThrow();
    final Dataset index = Datasets.all().stream().filter(d -> d.id().equals("INDEX_MASTER")).findFirst().orElseThrow();

    Row row(Dataset d, String json) { return Normalizer.toRow(d.columns(), j(json)); }

    @Test void numericEquivalentRepresentationsHashIdentically() {
        String a = "{\"symbol\":\"ITC\",\"quotes_date\":\"2026-11-02\",\"open\":100.50,\"close\":100}";
        String b = "{\"symbol\":\"ITC\",\"quotes_date\":\"2026-11-02\",\"open\":100.5,\"close\":\"100.000\"}";
        assertThat(row(quotes, a).hash()).isEqualTo(row(quotes, b).hash());
    }

    @Test void smallButRealNumericDifferenceChangesHash() {
        String a = "{\"symbol\":\"ITC\",\"quotes_date\":\"2026-11-02\",\"close\":100.125}";
        String b = "{\"symbol\":\"ITC\",\"quotes_date\":\"2026-11-02\",\"close\":100.126}";
        assertThat(row(quotes, a).hash()).isNotEqualTo(row(quotes, b).hash());
    }

    @Test void financialDecimalsDoNotPassThroughDouble() {
        Row r = row(quotes, "{\"symbol\":\"ITC\",\"quotes_date\":\"2026-11-02\",\"close\":0.1000000000000000055511}");
        assertThat((BigDecimal) r.values().get("close")).isEqualByComparingTo("0.1");   // scale 6, HALF_UP
        Row big = row(quotes, "{\"symbol\":\"ITC\",\"quotes_date\":\"2026-11-02\",\"volume\":9007199254740993}");
        assertThat(big.values().get("volume")).isEqualTo(9007199254740993L);             // > 2^53: exact
    }

    @Test void datesAcceptDocumentedFormatsAndNormaliseToIso() {
        assertThat(row(corp, "{\"symbol\":\"ITC\",\"action\":\"dividend\",\"ex_date\":\"04-Jun-2024\",\"subject\":\"s\"}").values().get("ex_date")).isEqualTo(LocalDate.of(2024, 6, 4));
        assertThat(row(quotes, "{\"symbol\":\"A\",\"quotes_date\":\"20240604\"}").values().get("quote_date")).isEqualTo(LocalDate.of(2024, 6, 4));
        assertThat(row(quotes, "{\"symbol\":\"A\",\"quotes_date\":\"2024-06-04T00:00:00+05:30\"}").values().get("quote_date")).isEqualTo(LocalDate.of(2024, 6, 4));
    }

    @Test void jsonFieldOrderDoesNotMatter_butArrayContentDoes() {
        String a = "{\"index_symbol\":\"N\",\"constituents\":[\"A\",\"B\"],\"market_cap\":1.5}";
        String b = "{\"market_cap\":1.50,\"constituents\":[\"A\",\"B\"],\"index_symbol\":\"N\"}";
        String c = "{\"index_symbol\":\"N\",\"constituents\":[\"B\",\"A\"],\"market_cap\":1.5}";
        assertThat(row(index, a).hash()).isEqualTo(row(index, b).hash());
        assertThat(row(index, a).hash()).isNotEqualTo(row(index, c).hash());
    }

    @Test void nullAndEmptyStringAreTreatedTheSame_butNullIsNotTheLiteralWord() {
        String nul = "{\"symbol\":\"A\",\"action\":\"x\",\"ex_date\":\"2024-01-01\",\"subject\":\"s\",\"dividend_type\":null}";
        String empty = "{\"symbol\":\"A\",\"action\":\"x\",\"ex_date\":\"2024-01-01\",\"subject\":\"s\",\"dividend_type\":\"  \"}";
        String word = "{\"symbol\":\"A\",\"action\":\"x\",\"ex_date\":\"2024-01-01\",\"subject\":\"s\",\"dividend_type\":\"null\"}";
        assertThat(row(corp, nul).hash()).isEqualTo(row(corp, empty).hash()).isNotEqualTo(row(corp, word).hash());
    }

    @Test void missingKeyOrBadTypeIsRejectedWithRule() {
        assertThatThrownBy(() -> row(quotes, "{\"quotes_date\":\"2024-01-01\"}")).isInstanceOf(RowValidationException.class).extracting("rule").isEqualTo("MISSING_REQUIRED");
        assertThatThrownBy(() -> row(quotes, "{\"symbol\":\"A\",\"quotes_date\":\"not-a-date\"}")).isInstanceOf(RowValidationException.class).extracting("rule").isEqualTo("INVALID_DATE");
        assertThatThrownBy(() -> row(quotes, "{\"symbol\":\"A\",\"quotes_date\":\"2024-01-01\",\"close\":\"abc\"}")).isInstanceOf(RowValidationException.class);
        assertThatThrownBy(() -> row(quotes, "{\"symbol\":\"A\",\"quotes_date\":\"2024-01-01\",\"volume\":1.5}")).isInstanceOf(RowValidationException.class);
    }

    @Test void businessKeyIsStableAndComposite() {
        assertThat(row(corp, "{\"symbol\":\"ITC\",\"action\":\"dividend\",\"ex_date\":\"04-Jun-2024\",\"subject\":\"Final\"}").businessKey()).isEqualTo("ITC|dividend|2024-06-04|Final");
    }

    @Test void changedFieldsNamesOnlyDifferingColumns() {
        Row a = row(quotes, "{\"symbol\":\"A\",\"quotes_date\":\"2024-01-01\",\"close\":1,\"open\":2}");
        Row b = row(quotes, "{\"symbol\":\"A\",\"quotes_date\":\"2024-01-01\",\"close\":1.5,\"open\":2.0}");
        assertThat(Normalizer.changedFields(quotes.columns(), a.values(), b.values())).containsExactly("close");
    }
}
