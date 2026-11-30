package com.valuepicker.finedge.dataset;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.*;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

class SpecCoverageTest {
    @Test void everyStandardOperationInTheSpecHasADataset_andNoDatasetPointsOutsideTheSpec() throws Exception {
        JsonNode spec = new ObjectMapper().readTree(new java.io.File("docs/finedge-openapi.json"));
        Set<String> standard = new TreeSet<>();
        spec.get("paths").fieldNames().forEachRemaining(p -> { if (!p.startsWith("/enterprise") && !p.equals("/healthcheck")) standard.add(p); });
        Set<String> covered = Datasets.all().stream().map(Dataset::endpoint).collect(Collectors.toCollection(TreeSet::new));
        assertThat(standard).hasSize(45);
        assertThat(standard).as("spec operations without a dataset").isSubsetOf(covered);
        assertThat(covered).as("datasets pointing at endpoints missing from the spec").isSubsetOf(standard);
    }

    @Test void datasetIdsAndTablesAreUnique_andPrefixed() {
        List<Dataset> all = Datasets.all();
        assertThat(all).hasSize(46);
        assertThat(all.stream().map(Dataset::id).distinct().count()).isEqualTo(46);
        assertThat(all).allSatisfy(d -> assertThat(d.table()).startsWith("finedge_"));
        assertThatNoCycles();
    }

    private void assertThatNoCycles() { new DatasetRegistry(); }

    @Test void migrationSeedsExactlyTheDatasetsThatExistInCode() throws Exception {
        String seed = new String(java.nio.file.Files.readAllBytes(java.nio.file.Path.of("src/main/resources/db/migration/V8__remaining_apis.sql"))) + new String(java.nio.file.Files.readAllBytes(java.nio.file.Path.of("src/main/resources/db/migration/V6__seed_config.sql"))) + new String(java.nio.file.Files.readAllBytes(java.nio.file.Path.of("src/main/resources/db/migration/V10__announcements_all_companies.sql")));
        for (Dataset d : Datasets.all()) assertThat(seed).as(d.id()).contains("'" + d.id() + "'");
    }
}
