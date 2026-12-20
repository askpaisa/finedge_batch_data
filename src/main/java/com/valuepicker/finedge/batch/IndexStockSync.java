package com.valuepicker.finedge.batch;

import com.valuepicker.finedge.config.FinedgeProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.StepContribution;
import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.repeat.RepeatStatus;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/** Last step of the index-master load (finedge.sync.index-stocks=true): brings public.index_stock_mapping up to date for existing indexes. */
@Component
public class IndexStockSync implements Tasklet {
    private static final Logger log = LoggerFactory.getLogger(IndexStockSync.class);
    private final JdbcTemplate jdbc; private final FinedgeProperties props; private final String remove, add;

    public IndexStockSync(JdbcTemplate jdbc, FinedgeProperties props) throws IOException {
        this.jdbc = jdbc; this.props = props;
        this.remove = new ClassPathResource("sql/sync_index_stocks_remove.sql").getContentAsString(StandardCharsets.UTF_8);
        this.add = new ClassPathResource("sql/sync_index_stocks_add.sql").getContentAsString(StandardCharsets.UTF_8);
    }

    public boolean appliesTo(String datasetId) { return props.getSync().isIndexStocks() && "INDEX_MASTER".equals(datasetId); }

    @Override public RepeatStatus execute(StepContribution contribution, ChunkContext chunkContext) {
        jdbc.query("SELECT pg_advisory_xact_lock(hashtext('finedge-index-stock-sync'))", rs -> { });
        int removed = jdbc.update(remove), added = jdbc.update(add);
        contribution.incrementWriteCount(removed + added);
        log.info("index_stock_mapping: {} members added, {} removed", added, removed);
        return RepeatStatus.FINISHED;
    }
}
