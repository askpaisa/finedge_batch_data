package com.valuepicker.finedge.dataset;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.valuepicker.finedge.dataset.ColumnDef.ColType;
import com.valuepicker.finedge.exception.FinedgeExceptions.DependencyUnmetException;
import com.valuepicker.finedge.exception.FinedgeExceptions.SchemaException;

import java.time.LocalDate;
import java.util.*;

import static com.valuepicker.finedge.dataset.ColumnDef.*;

/** The verified FineEdge datasets implemented by this service (contracts: docs/finedge-openapi.json). */
public final class Datasets {
    private Datasets() {}

    public static Dataset byId(String id) { return all().stream().filter(d -> d.id().equals(id)).findFirst().orElseThrow(() -> new com.valuepicker.finedge.exception.FinedgeExceptions.NotFoundResourceException("Unknown dataset " + id)); }

    public static List<Dataset> all() {
        List<Dataset> all = new ArrayList<>(List.of(stockSymbols(), holidays(), indexMaster(), corporateActions(), symbolChanges(), nameChanges(), dailyQuotes(), indexPrices()));
        all.addAll(ExtraDatasets.all());
        return List.copyOf(all);
    }

    // ---- base ---------------------------------------------------------------------------------------------------
    abstract static class Base implements Dataset {
        private final String id, table, endpoint, dateColumn; private final boolean ranged;
        private final List<ColumnDef> columns; private final List<String> deps;
        Base(String id, String table, String endpoint, String dateColumn, boolean ranged, List<String> deps, ColumnDef... cols) {
            this.id = id; this.table = table; this.endpoint = endpoint; this.dateColumn = dateColumn; this.ranged = ranged;
            this.deps = deps; this.columns = List.of(cols);
        }
        public String id() { return id; } public String table() { return table; } public String endpoint() { return endpoint; }
        public List<ColumnDef> columns() { return columns; } public List<String> dependsOn() { return deps; }
        public String dateColumn() { return dateColumn; } public boolean dateRanged() { return ranged; }

        /** Response must be a JSON array of objects. */
        static List<ObjectNode> asObjectArray(JsonNode body, String what) {
            if (!body.isArray()) throw new SchemaException(what + ": expected JSON array but got " + body.getNodeType());
            List<ObjectNode> out = new ArrayList<>();
            for (JsonNode n : body) {
                if (!n.isObject()) throw new SchemaException(what + ": array element is not an object");
                out.add((ObjectNode) n);
            }
            return out;
        }
        static List<Partition> windows(String prefix, LocalDate from, LocalDate to, int windowDays, Map<String, String> scope) {
            List<Partition> out = new ArrayList<>();
            for (LocalDate s = from; !s.isAfter(to); s = s.plusDays(windowDays)) {
                LocalDate e = s.plusDays(windowDays - 1L); if (e.isAfter(to)) e = to;
                out.add(new Partition(prefix + s + ".." + e, scope, s, e));
            }
            return out;
        }
    }

    abstract static class Snapshot extends Base {
        Snapshot(String id, String table, String endpoint, ColumnDef... cols) { super(id, table, endpoint, null, false, List.of(), cols); }
        public List<Partition> plan(PlanContext ctx) { return List.of(new Partition("ALL", Map.of(), null, null)); }
        public List<ObjectNode> fetch(ApiFetcher api, Partition p) { return asObjectArray(api.get(endpoint(), Map.of(), Map.of()), id()); }
    }

    abstract static class RangedAllSymbols extends Base {
        RangedAllSymbols(String id, String table, String endpoint, String dateColumn, ColumnDef... cols) { super(id, table, endpoint, dateColumn, true, List.of(), cols); }
        /** Largest window (days, inclusive) the API accepts; FineEdge answers HTTP 400 beyond it. */
        int maxWindowDays() { return Integer.MAX_VALUE; }
        public List<Partition> plan(PlanContext ctx) { return windows("", ctx.from(), ctx.to(), Math.min(ctx.windowDays(), maxWindowDays()), Map.of()); }
    }

    // ---- snapshots ----------------------------------------------------------------------------------------------
    static Dataset stockSymbols() {   // GET /api/v1/stock-symbols -> [stock]
        return new Snapshot("STOCK_SYMBOLS", "finedge_stock_symbol", "/api/v1/stock-symbols",
                key(ColType.TEXT, "symbol"), text("nse_code"), text("bse_code"), text("name"), bool("consolidated_ind")) {
            @Override public boolean rowAllowlist() { return true; }
        };
    }

    static Dataset holidays() {       // GET /api/v1/holidays-calendar -> [holidays]
        return new Snapshot("HOLIDAYS", "finedge_market_holiday", "/api/v1/holidays-calendar",
                key(ColType.DATE, "trading_date"), text("description"), text("week_day")) {};
    }

    static Dataset indexMaster() {    // GET /api/v1/index/master -> [IndexMasterResp]
        return new Snapshot("INDEX_MASTER", "finedge_index_master", "/api/v1/index/master",
                key(ColType.TEXT, "index_symbol"), text("index_name"), text("exchange"), text("index_type"), text("index_sub_type"),
                text("description"), num("market_cap", 4), text("rebalance_frequency"), json("constituents")) {};
    }

    // ---- date-range, all symbols --------------------------------------------------------------------------------
    static Dataset corporateActions() {   // GET /api/v1/corporate-actions/all?from_date&to_date -> [corpAction]
        return new RangedAllSymbols("CORPORATE_ACTIONS", "finedge_corporate_action", "/api/v1/corporate-actions/all", "ex_date",
                key(ColType.TEXT, "symbol"), key(ColType.TEXT, "action"), key(ColType.DATE, "ex_date"), key(ColType.TEXT, "subject"),
                text("dividend_type"), num("amount", 6), num("adj_amount", 6), bigint("timestamp_unix")) {
            @Override int maxWindowDays() { return 30; }   // verified live: from_date more than 30 days before to_date -> HTTP 400
            @Override public int lookaheadDays() { return 60; }   // announced, upcoming ex-dates
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                return asObjectArray(api.get(endpoint(), Map.of(), Map.of("from_date", p.from().toString(), "to_date", p.to().toString())), id());
            }
        };
    }

    static Dataset symbolChanges() {      // GET /api/v1/symbol-changes?from_date&to_date (both required) -> [SymbolChange]
        return new RangedAllSymbols("SYMBOL_CHANGES", "finedge_symbol_change", "/api/v1/symbol-changes", "change_date",
                key(ColType.TEXT, "old_symbol"), key(ColType.TEXT, "new_symbol"), key(ColType.DATE, "change_date", "date"), text("company_name")) {
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                return asObjectArray(api.get(endpoint(), Map.of(), Map.of("from_date", p.from().toString(), "to_date", p.to().toString())), id());
            }
        };
    }

    static Dataset nameChanges() {        // GET /api/v1/name-changes?from_date&to_date (both required) -> [NameChange]
        return new RangedAllSymbols("NAME_CHANGES", "finedge_name_change", "/api/v1/name-changes", "change_date",
                key(ColType.TEXT, "symbol"), key(ColType.DATE, "change_date", "date"), key(ColType.TEXT, "old_name"), key(ColType.TEXT, "new_name")) {
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                return asObjectArray(api.get(endpoint(), Map.of(), Map.of("from_date", p.from().toString(), "to_date", p.to().toString())), id());
            }
        };
    }

    // ---- per-symbol / per-index fan-out -------------------------------------------------------------------------
    /** GET /api/v2/daily-quotes/{symbol}?from=<year>&to=<year> -> {symbol, ticker, price:[hqPriceExample]}. One partition per symbol per year. */
    static Dataset dailyQuotes() {
        return new Base("DAILY_QUOTES", "finedge_daily_quote", "/api/v2/daily-quotes/{symbol}", "quote_date", true, List.of("STOCK_SYMBOLS"),
                key(ColType.TEXT, "symbol"), key(ColType.DATE, "quote_date", "quotes_date"), text("ticker"),
                num("open", 6), num("high", 6), num("low", 6), num("close", 6), num("prev_close", 6), num("change_pct", 6), bigint("volume")) {
            public List<Partition> plan(PlanContext ctx) {
                List<String> symbols = new ArrayList<>(ctx.reference("finedge_stock_symbol", "symbol"));
                if (symbols.isEmpty()) throw new DependencyUnmetException("finedge_stock_symbol is empty; run STOCK_SYMBOLS first");
                Collections.sort(symbols);
                List<Partition> out = new ArrayList<>();
                for (String s : symbols)
                    for (int y = ctx.from().getYear(); y <= ctx.to().getYear(); y++) {
                        LocalDate ys = LocalDate.of(y, 1, 1), ye = LocalDate.of(y, 12, 31);
                        out.add(new Partition(s + ":" + y, Map.of("symbol", s), ys.isBefore(ctx.from()) ? ctx.from() : ys, ye.isAfter(ctx.to()) ? ctx.to() : ye));
                    }
                return out;
            }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                String sym = p.scope().get("symbol"); String year = p.key().substring(p.key().lastIndexOf(':') + 1);
                JsonNode body = api.get(endpoint(), Map.of("symbol", sym), Map.of("from", year, "to", year));
                if (!body.isObject() || !body.path("price").isArray()) throw new SchemaException("DAILY_QUOTES: expected object with price[] for " + sym);
                List<ObjectNode> out = new ArrayList<>();
                for (JsonNode n : body.get("price")) {
                    if (!n.isObject()) throw new SchemaException("DAILY_QUOTES: price element is not an object");
                    ObjectNode o = ((ObjectNode) n).deepCopy();
                    o.put("symbol", sym);   // key comes from the request scope (authoritative), not the payload
                    if (body.hasNonNull("ticker")) o.set("ticker", body.get("ticker"));
                    out.add(o);
                }
                return filterWindow(out, "quotes_date", p);
            }
        };
    }

    /** GET /api/v1/index/market-price/historical?index_symbol&from_date&to_date -> {index_symbol, rows:[...]}. */
    static Dataset indexPrices() {
        return new Base("INDEX_PRICES", "finedge_index_price_daily", "/api/v1/index/market-price/historical", "quote_date", true, List.of("INDEX_MASTER"),
                key(ColType.TEXT, "index_symbol"), key(ColType.DATE, "quote_date"), num("open_price", 6), num("high_price", 6), num("low_price", 6),
                num("close_price", 6), num("points_change", 6), num("change_pct", 6), num("turnover", 6), num("volume", 2)) {
            public List<Partition> plan(PlanContext ctx) {
                List<String> idx = new ArrayList<>(ctx.reference("finedge_index_master", "index_symbol"));
                if (idx.isEmpty()) throw new DependencyUnmetException("finedge_index_master is empty; run INDEX_MASTER first");
                Collections.sort(idx);
                List<Partition> out = new ArrayList<>();
                for (String s : idx) out.addAll(windows(s + ":", ctx.from(), ctx.to(), ctx.windowDays(), Map.of("index_symbol", s)));
                return out;
            }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                String sym = p.scope().get("index_symbol");
                JsonNode body = api.get(endpoint(), Map.of(), Map.of("index_symbol", sym, "from_date", p.from().toString(), "to_date", p.to().toString()));
                JsonNode rowsNode = body.path("rows");
                if (!body.isObject() || !(rowsNode.isArray() || rowsNode.isNull())) throw new SchemaException("INDEX_PRICES: expected object with rows[] for " + sym);   // rows:null = index has no data (verified live)
                List<ObjectNode> out = new ArrayList<>();
                for (JsonNode n : rowsNode) {
                    if (!n.isObject()) throw new SchemaException("INDEX_PRICES: rows element is not an object");
                    ObjectNode o = ((ObjectNode) n).deepCopy(); o.put("index_symbol", sym); out.add(o);
                }
                return filterWindow(out, "quote_date", p);
            }
        };
    }

    /**
     * Restricts rows of a symbol-keyed snapshot dataset (JSON field "symbol") to the allowlist and reports allowlisted symbols the source did not return.
     * Datasets without a "symbol" key, date-ranged datasets, or an empty allowlist pass through untouched.
     */
    public static List<ObjectNode> applyAllowlist(Dataset ds, List<ObjectNode> rows, List<String> allowlist, java.util.function.Consumer<String> onMissing) {
        if (allowlist == null || allowlist.isEmpty() || !ds.rowAllowlist()) return rows;
        List<ObjectNode> kept = new ArrayList<>(); Set<String> seen = new HashSet<>();
        for (ObjectNode r : rows) {
            String s = r.path("symbol").asText("").trim().toUpperCase(java.util.Locale.ROOT);
            if (allowlist.contains(s)) { kept.add(r); seen.add(s); }
        }
        if (ds.allowlistMustAppear()) for (String a : allowlist) if (!seen.contains(a)) onMissing.accept(a);
        return kept;
    }

    /** Drops rows outside the partition window (API granularity for quotes is a whole year). Unparseable dates are kept so validation reports them. */
    static List<ObjectNode> filterWindow(List<ObjectNode> rows, String dateField, Partition p) {
        List<ObjectNode> out = new ArrayList<>();
        for (ObjectNode r : rows) {
            try {
                LocalDate d = Normalizer.parseDate(r.path(dateField).asText(""));
                if (d != null && ((p.from() != null && d.isBefore(p.from())) || (p.to() != null && d.isAfter(p.to())))) continue;
            } catch (RuntimeException ignore) { /* keep for validation */ }
            out.add(r);
        }
        return out;
    }
}
