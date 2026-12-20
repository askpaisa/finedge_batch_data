package com.valuepicker.finedge.integration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.context.TestPropertySource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@TestPropertySource(properties = "finedge.sync.index-stocks=true")
class IndexStockSyncIT extends AbstractIT {
    @BeforeEach void targetTables() {
        drop();
        jdbc.execute("CREATE TABLE stock_master(id int PRIMARY KEY, symbol text, exchange text)");
        jdbc.execute("CREATE TABLE nifty_index_master(index_id int PRIMARY KEY, index_code text, index_name text)");
        jdbc.execute("CREATE TABLE index_stock_mapping(index_stock_id serial PRIMARY KEY, index_id int, stock_id int, effective_from date NOT NULL DEFAULT current_date, effective_to date)");
        jdbc.update("INSERT INTO stock_master VALUES (1,'AAA','NSE'), (2,'BBB','NSE'), (3,'CCC','NSE'), (4,'DDD','NSE')");
        jdbc.update("INSERT INTO nifty_index_master VALUES (10,'NIFTYOILGAS','Nifty Oil & Gas'), (20,'NIFTYBIG','Nifty Big')");
        jdbc.update("INSERT INTO index_stock_mapping(index_id, stock_id, effective_from) VALUES (10,1,'2025-08-31'), (10,2,'2025-08-31'), (20,1,'2025-08-31'), (20,2,'2025-08-31'), (20,3,'2025-08-31')");
        ROUTES.put("/api/v1/index/master", r -> json("[" + index("NIFTY OIL AND GAS INDEX", "A", "\"BBB\",\"CCC\",\"NOTLISTED\"") + ","
                + index("NIFTY BIG", "B", "\"DDD\"") + "," + index("NIFTY BRAND NEW", "C", "\"AAA\"") + "]"));   // BIG: 1 of 3 = truncated; BRAND NEW: not ours
    }

    @AfterEach void drop() {
        jdbc.execute("DROP TABLE IF EXISTS index_stock_mapping"); jdbc.execute("DROP TABLE IF EXISTS nifty_index_master"); jdbc.execute("DROP TABLE IF EXISTS stock_master");
    }

    static String index(String name, String symbol, String members) {
        return "{\"index_symbol\":\"" + symbol + "\",\"index_name\":\"" + name + "\",\"exchange\":\"NSE\",\"constituents\":[" + members + "]}";
    }

    List<String> active() {
        return jdbc.queryForList("SELECT index_id||':'||stock_id FROM index_stock_mapping WHERE effective_to IS NULL ORDER BY 1", String.class);
    }

    @Test void membersAreAddedAndRemovedOnlyForExistingIndexes_andRerunsChangeNothing() {
        assertThat(run("ingest-index_master", "FULL")).isEqualTo("COMPLETED");
        assertThat(active()).containsExactly("10:2", "10:3", "20:1", "20:2", "20:3");          // oil & gas updated; truncated list left alone
        assertThat(jdbc.queryForObject("SELECT count(*) FROM index_stock_mapping WHERE index_id=10 AND stock_id=1", Long.class)).isZero();   // departed member deleted
        assertThat(count("nifty_index_master")).isEqualTo(2);                                  // no index created
        long rows = count("index_stock_mapping");
        assertThat(run("ingest-index_master", "FULL")).isEqualTo("COMPLETED");
        assertThat(count("index_stock_mapping")).isEqualTo(rows);
        assertThat(active()).hasSize(5);
    }
}
