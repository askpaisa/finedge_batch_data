package com.valuepicker.finedge.dataset;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.valuepicker.finedge.dataset.ColumnDef.ColType;
import com.valuepicker.finedge.exception.FinedgeExceptions.DependencyUnmetException;
import com.valuepicker.finedge.exception.FinedgeExceptions.SchemaException;

import java.time.LocalDate;
import java.util.*;

import static com.valuepicker.finedge.dataset.ColumnDef.*;

/**
 * The remaining 37 standard FineEdge operations. Shapes were observed live for ITC, RELIANCE and HDFCBANK (docs/finedge-openapi.json for the rest).
 * Deep per-company documents (financial statements, ratios, shareholding views, ...) live in finedge_company_document as canonical JSONB because their
 * line items differ per company type (a bank has no inventory); flat feeds get typed tables.
 */
public final class ExtraDatasets {
    private ExtraDatasets() {}
    static final JsonNodeFactory F = JsonNodeFactory.instance;
    static final List<String> S = List.of("s", "c");   // standalone / consolidated

    record Variant(String key, Map<String, String> query) {}
    /** Turns one response into fully formed rows (symbol/dataset/variant already injected by the caller's lambda). */
    interface Extract { List<ObjectNode> rows(JsonNode body, String symbol, String variant); }

    public static List<Dataset> all() {
        List<Dataset> l = new ArrayList<>();
        // ---- deep per-company documents -> finedge_company_document ----
        List<Variant> stmt = new ArrayList<>(), basic = new ArrayList<>(), metrics = new ArrayList<>(), ratios = new ArrayList<>(), annualPr = new ArrayList<>(), seg = new ArrayList<>(), notes = new ArrayList<>(), qa = new ArrayList<>();
        for (String t : S) {
            for (String c : List.of("pl", "bs", "cf"))
                for (String p : List.of("ttm", "annual", "quarterly", "halfyearly", "ytd")) {
                    if ((c.equals("pl") && p.equals("ytd")) || (!c.equals("pl") && p.equals("ttm"))) continue;   // FineEdge: "combination ... is invalid" (verified live)
                    stmt.add(new Variant(t + "|" + c + "|" + p, Map.of("statement_type", t, "statement_code", c, "period", p)));
                }
            for (String c : List.of("pl", "bs", "cf")) basic.add(new Variant(t + "|" + c, Map.of("statement_type", t, "statement_code", c)));
            for (String r : List.of("gr", "av", "cu")) metrics.add(new Variant(t + "|" + r, Map.of("statement_type", t, "ratio_type", r)));
            for (String r : List.of("pr", "le", "li", "ef")) ratios.add(new Variant(t + "|" + r, Map.of("statement_type", t, "ratio_type", r)));
            annualPr.add(new Variant(t, Map.of("statement_type", t)));
            for (String c : List.of("pl", "bs")) for (String p : List.of("quarterly", "annual", "halfyearly", "ttm")) seg.add(new Variant(t + "|" + c + "|" + p, Map.of("statement_type", t, "statement_code", c, "period", p)));
            for (String p : List.of("quarterly", "annual")) notes.add(new Variant(t + "|" + p, Map.of("statement_type", t, "period", p)));
        }
        for (String p : List.of("quarterly", "annual")) qa.add(new Variant(p, Map.of("period", p)));
        List<Variant> none = List.of(new Variant("-", Map.of()));

        l.add(doc("FINANCIALS", "/api/v1/financials/{symbol}", stmt, list("financials", "period_end")));
        l.add(doc("BASIC_FINANCIALS", "/api/v1/basic-financials/{symbol}", basic, list("ratios", "header")));
        l.add(doc("FINANCIAL_METRICS", "/api/v1/financial-metrics/{symbol}", metrics, single("financial_metrics")));
        l.add(doc("RATIOS", "/api/v1/ratios/{symbol}", ratios, list("ratios", "header")));
        l.add(doc("ANNUAL_PRICE_RATIOS", "/api/v1/annual-price-ratios/{symbol}", annualPr, list("price_ratios", "header")));
        l.add(doc("SEGMENT_REVENUE", "/api/v1/segment-revenue/{symbol}", seg, list("segment_revenues", "header")));
        l.add(doc("NOTES", "/api/v1/notes/{symbol}", notes, list("notes", "period_end")));
        l.add(doc("SH_PATTERN", "/api/v1/shareholdings/pattern/{symbol}", qa, single(null)));
        l.add(doc("SH_SUMMARY", "/api/v1/shareholdings/summary/{symbol}", qa, list("summary", "header")));
        l.add(doc("SH_DISTRIBUTION", "/api/v1/shareholdings/distribution/{symbol}", qa, list("distributions", "date_header")));
        l.add(doc("SH_OWNERSHIP_HISTORY", "/api/v1/shareholdings/ownership-history/{symbol}", qa, list("ownership_history", "header")));
        l.add(doc("SH_BENEFICIAL_OWNERS", "/api/v1/shareholdings/beneficial-owners/{symbol}", qa, list("beneficial_owners", "header")));
        l.add(doc("SH_DECLARATION", "/api/v1/shareholdings/declaration/{symbol}", qa, list("declaration", "header")));
        l.add(doc("SH_OWNERSHIP_CURRENT", "/api/v1/shareholdings/ownership-current/{symbol}", none, ownershipCurrent()));
        List<Variant> ca = new ArrayList<>();
        for (String a : List.of("split", "bonus", "rights")) ca.add(new Variant(a, Map.of("corp_action", a)));
        l.add(doc("CORP_ACTION_EVENT", "/api/v1/corporate-actions/{corp_action}/{symbol}", ca, (body, sym, v) -> {
            List<ObjectNode> out = new ArrayList<>();
            for (JsonNode e : arr(body, v, "CORP_ACTION_EVENT")) out.add(docRow(sym, "CORP_ACTION_EVENT", v, e.path("date").asText("") + "|" + e.path("action").asText(""), e));
            return out;
        }));
        // ---- typed per-company feeds ----
        l.add(companyProfile()); l.add(dividends()); l.add(companyReports());
        l.add(dailyPriceRatios()); l.add(dailyQuotesV1());
        l.add(liveQuote("LIVE_QUOTE_V1", "/api/v1/quote", "V1")); l.add(liveQuote("LIVE_QUOTE_V2", "/api/v2/quote", "V2"));
        l.add(peers());
        l.add(announcements("ANNOUNCEMENTS", "finedge_company_announcement", "ANNOUNCEMENT", "/api/v1/corp-announcements"));
        l.add(allCompanies("ANNOUNCEMENTS_ALL", "finedge_company_announcement", "ANNOUNCEMENT", "/api/v1/corp-announcements"));
        l.add(allCompanies("CREDIT_RATINGS", "finedge_credit_rating", "CREDIT_RATING", "/api/v1/credit-ratings"));
        l.add(announcements("INVESTOR_TRANSCRIPTS", "finedge_company_announcement", "INVESTOR_TRANSCRIPT", "/api/v1/investor-call-transcripts"));
        l.add(allCompanies("INVESTOR_PRESENTATIONS", "finedge_investor_presentation", "INVESTOR_PRESENTATION", "/api/v1/investor-presentations"));
        // ---- index / market-wide ----
        l.add(indexValuation()); l.add(indexPriceReturns()); l.add(indexDailyFeed()); l.add(stockSearch());
        // ---- not entitled to the current key (built from the published spec; unverified live) ----
        l.add(ipoCalendar()); l.add(resultsCalendar()); l.add(dataRefresh());
        l.add(commodityList()); l.add(commodityPrice()); l.add(commodityPctChange());
        return l;
    }

    // ======================================================================================================== helpers
    static List<String> symbols(Dataset.PlanContext ctx) {
        List<String> s = new ArrayList<>(ctx.reference("finedge_stock_symbol", "symbol"));
        if (s.isEmpty()) throw new DependencyUnmetException("finedge_stock_symbol is empty; run STOCK_SYMBOLS first");
        Collections.sort(s);
        return s;
    }
    static ObjectNode copy(JsonNode n, String what) {
        if (!n.isObject()) throw new SchemaException(what + ": expected an object element");
        return ((ObjectNode) n).deepCopy();
    }
    static JsonNode arr(JsonNode body, String field, String what) {
        JsonNode a = field == null ? body : body.path(field);
        if (a.isNull()) return F.arrayNode();   // FineEdge answers {"rows": null} for entities without data (verified live); a MISSING field is still a schema error
        if (!a.isArray()) throw new SchemaException(what + ": expected array '" + field + "'");
        return a;
    }
    static ObjectNode docRow(String sym, String ds, String variant, String key, JsonNode payload) {
        ObjectNode o = F.objectNode();
        o.put("symbol", sym); o.put("dataset_id", ds); o.put("variant", variant); o.put("doc_key", key); o.set("payload", payload);
        return o;
    }
    /** Guarantees unique doc_keys inside a partition (duplicates get #2, #3 ...) so one source quirk cannot break a whole load. */
    static List<ObjectNode> uniqueKeys(List<ObjectNode> rows) {
        Map<String, Integer> seen = new HashMap<>();
        for (ObjectNode r : rows) {
            String k = r.get("doc_key").asText(); int n = seen.merge(k, 1, Integer::sum);
            if (n > 1) r.put("doc_key", k + "#" + n);
        }
        return rows;
    }
    static Extract list(String field, String keyField) {
        return (body, sym, v) -> {
            List<ObjectNode> out = new ArrayList<>();
            for (JsonNode e : arr(body, field, field)) {
                JsonNode k = e.path(keyField);
                if (k.isMissingNode() || k.isNull()) throw new SchemaException(field + ": element without '" + keyField + "'");
                out.add(docRow(sym, "", v, k.asText(), e));
            }
            return out;
        };
    }
    static Extract single(String field) {
        return (body, sym, v) -> {
            JsonNode payload = field == null ? body : body.path(field);
            if (!payload.isObject()) throw new SchemaException("expected object" + (field == null ? "" : " '" + field + "'"));
            return List.of(docRow(sym, "", v, "-", payload));
        };
    }
    static Extract ownershipCurrent() {
        return (body, sym, v) -> {
            List<ObjectNode> out = new ArrayList<>();
            for (JsonNode e : arr(body, "ownerships", "ownerships")) {
                // NOTE: the response's top-level "quarter" is deliberately NOT stored: it returns a different value on successive calls (verified live).
                out.add(docRow(sym, "", v, e.path("sh_index").asText("") + "|" + e.path("shareholder_name").asText(""), copy(e, "ownerships")));
            }
            return out;
        };
    }

    /** Document dataset: partitions = allowlisted symbol x variant. */
    static Dataset doc(String id, String endpoint, List<Variant> variants, Extract ex) {
        Map<String, Variant> byKey = new LinkedHashMap<>(); for (Variant v : variants) byKey.put(v.key(), v);
        return new Datasets.Base(id, "finedge_company_document", endpoint, null, false, List.of("STOCK_SYMBOLS"),
                key(ColType.TEXT, "symbol"), key(ColType.TEXT, "dataset_id"), key(ColType.TEXT, "variant"), key(ColType.TEXT, "doc_key"),
                new ColumnDef("payload", "payload", ColType.JSONB, false, true, 0)) {
            public List<Partition> plan(PlanContext ctx) {
                List<Partition> out = new ArrayList<>();
                for (String s : symbols(ctx)) for (Variant v : variants)
                    out.add(new Partition(s + "|" + v.key(), Map.of("symbol", s, "dataset_id", id, "variant", v.key()), null, null));
                return out;
            }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                String sym = p.scope().get("symbol"), vk = p.scope().get("variant"); Variant v = byKey.get(vk);
                Map<String, String> vars = new HashMap<>(); vars.put("symbol", sym);
                Map<String, String> q = new HashMap<>(v.query());
                if (endpoint.contains("{corp_action}")) vars.put("corp_action", q.remove("corp_action"));
                List<ObjectNode> rows = ex.rows(api.get(endpoint, vars, q), sym, vk);
                for (ObjectNode r : rows) r.put("dataset_id", id);
                return uniqueKeys(rows);
            }
        };
    }

    /** Per-symbol feed base: one partition per allowlisted symbol (optionally x extra dimension). */
    abstract static class Feed extends Datasets.Base {
        Feed(String id, String table, String endpoint, String dateColumn, boolean ranged, List<String> deps, ColumnDef... cols) { super(id, table, endpoint, dateColumn, ranged, deps, cols); }
        public List<Partition> plan(PlanContext ctx) {
            List<Partition> out = new ArrayList<>();
            for (String s : symbols(ctx)) out.add(new Partition(s, Map.of("symbol", s), null, null));
            return out;
        }
    }
    static final List<String> NEEDS_SYMBOLS = List.of("STOCK_SYMBOLS");

    static Dataset companyProfile() {
        return new Feed("COMPANY_PROFILE", "finedge_company_profile", "/api/v1/company-profile/{symbol}", null, false, NEEDS_SYMBOLS,
                key(ColType.TEXT, "symbol"), text("nse_code"), text("bse_code"), text("name"), text("sector"), text("macro_sector"), text("industry"), text("sub_industry"),
                text("description"), text("website"), num("market_cap", 4)) {
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                ObjectNode o = copy(api.get(endpoint(), Map.of("symbol", p.scope().get("symbol")), Map.of()), id());
                o.put("symbol", p.scope().get("symbol")); return List.of(o);
            }
        };
    }

    static Dataset dividends() {
        return new Feed("DIVIDENDS", "finedge_dividend", "/api/v1/dividend/{symbol}", null, false, NEEDS_SYMBOLS,
                key(ColType.TEXT, "symbol"), keyDate("ex_date", "date"), key(ColType.TEXT, "subject"), text("dividend_type"), num("amount", 6), num("adj_amount", 6)) {
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                String sym = p.scope().get("symbol"); List<ObjectNode> out = new ArrayList<>();
                for (JsonNode e : arr(api.get(endpoint(), Map.of("symbol", sym), Map.of()), "dividend", id())) { ObjectNode o = copy(e, id()); o.put("symbol", sym); out.add(o); }
                return out;
            }
        };
    }

    static Dataset companyReports() {
        return new Feed("COMPANY_REPORTS", "finedge_company_report", "/api/v1/company-reports/{symbol}", null, false, NEEDS_SYMBOLS,
                key(ColType.TEXT, "symbol"), key(ColType.TEXT, "period"), new ColumnDef("report_year", "year", ColType.BIGINT, true, true, 0), keyDate("to_date", "to_date"),
                text("bse_url"), text("nse_url")) {
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                String sym = p.scope().get("symbol"); List<ObjectNode> out = new ArrayList<>();
                for (JsonNode e : arr(api.get(endpoint(), Map.of("symbol", sym), Map.of()), "reports", id())) { ObjectNode o = copy(e, id()); o.put("symbol", sym); out.add(o); }
                return out;
            }
        };
    }

    /** symbol x statement_type x calendar year partitions (API takes year granularity). */
    static Dataset dailyPriceRatios() {
        return new Datasets.Base("DAILY_PRICE_RATIOS", "finedge_price_ratio_daily", "/api/v1/daily-price-ratios/{symbol}", "quote_date", true, NEEDS_SYMBOLS,
                key(ColType.TEXT, "symbol"), key(ColType.TEXT, "statement_type"), keyDate("quote_date", "quote_date"),
                num("pe", 6), num("pb", 6), num("ptb", 6), num("ps", 6), num("pfcf", 6)) {
            public List<Partition> plan(PlanContext ctx) {
                List<Partition> out = new ArrayList<>();
                for (String s : symbols(ctx)) for (String t : S) out.addAll(yearPartitions(s + ":" + t, ctx, Map.of("symbol", s, "statement_type", t)));
                return out;
            }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                String sym = p.scope().get("symbol"), t = p.scope().get("statement_type"), y = p.key().substring(p.key().lastIndexOf(':') + 1);
                JsonNode body = api.get(endpoint(), Map.of("symbol", sym), Map.of("statement_type", t, "from", y, "to", y));
                List<ObjectNode> out = new ArrayList<>();
                for (JsonNode e : arr(body, "price_ratios", id())) { ObjectNode o = copy(e, id()); o.put("symbol", sym); o.put("statement_type", t); out.add(o); }
                return Datasets.filterWindow(out, "quote_date", p);
            }
        };
    }

    static List<Partition> yearPartitions(String prefix, Dataset.PlanContext ctx, Map<String, String> scope) {
        List<Partition> out = new ArrayList<>();
        for (int y = ctx.from().getYear(); y <= ctx.to().getYear(); y++) {
            LocalDate ys = LocalDate.of(y, 1, 1), ye = LocalDate.of(y, 12, 31);
            out.add(new Partition(prefix + ":" + y, scope, ys.isBefore(ctx.from()) ? ctx.from() : ys, ye.isAfter(ctx.to()) ? ctx.to() : ye));
        }
        return out;
    }

    static Dataset dailyQuotesV1() {
        return new Datasets.Base("DAILY_QUOTES_V1", "finedge_daily_quote_v1", "/api/v1/daily-quotes/{symbol}", "quote_date", true, NEEDS_SYMBOLS,
                key(ColType.TEXT, "symbol"), keyDate("quote_date", "quote_date"), num("open_price", 6), num("high_price", 6), num("low_price", 6), num("close_price", 6), bigint("volume")) {
            public List<Partition> plan(PlanContext ctx) {
                List<Partition> out = new ArrayList<>();
                for (String s : symbols(ctx)) out.addAll(yearPartitions(s, ctx, Map.of("symbol", s)));
                return out;
            }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                String sym = p.scope().get("symbol"), y = p.key().substring(p.key().lastIndexOf(':') + 1);
                JsonNode body = api.get(endpoint(), Map.of("symbol", sym), Map.of("from", y, "to", y));
                List<ObjectNode> out = new ArrayList<>();
                for (JsonNode e : arr(body, "price", id())) { ObjectNode o = copy(e, id()); o.put("symbol", sym); out.add(o); }
                return Datasets.filterWindow(out, "quote_date", p);
            }
        };
    }

    /** Point-in-time quote snapshot; every run appends one row per symbol (keyed by FineEdge's trade time). Cannot be reconciled. */
    static Dataset liveQuote(String id, String endpoint, String source) {
        return new Feed(id, "finedge_live_quote", endpoint, null, false, NEEDS_SYMBOLS,
                key(ColType.TEXT, "symbol"), key(ColType.TEXT, "source"), keyTs("trade_time", "tradetime"), text("change_text"),
                num("current_price", 6), num("open_price", 6), num("high_price", 6), num("low_price", 6), num("high52", 6), num("low52", 6), num("market_cap", 4),
                bigint("shares"), bigint("volume")) {
            { /* change is a text such as "1.56%" */ }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                String sym = p.scope().get("symbol");
                JsonNode body = api.get(endpoint(), Map.of(), Map.of("symbol", sym));
                JsonNode q = body.path(sym);
                if (!q.isObject()) throw new SchemaException(id() + ": expected object keyed by symbol " + sym);
                ObjectNode o = copy(q, id()); o.put("symbol", sym); o.put("source", source); o.set("change_text", o.get("change")); return List.of(o);
            }
            @Override public boolean reconcilable() { return false; }
        };
    }

    static Dataset peers() {
        return new Datasets.Base("PEERS", "finedge_peer", "/api/v1/peers/{symbol}", null, false, NEEDS_SYMBOLS,
                key(ColType.TEXT, "symbol"), key(ColType.TEXT, "peer_group"), key(ColType.TEXT, "peer_symbol")) {
            public List<Partition> plan(PlanContext ctx) {
                List<Partition> out = new ArrayList<>();
                for (String s : symbols(ctx)) for (String g : List.of("sector", "industry", "sub_industry", "macro_sector"))
                    out.add(new Partition(s + "|" + g, Map.of("symbol", s, "peer_group", g), null, null));
                return out;
            }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                String sym = p.scope().get("symbol"), g = p.scope().get("peer_group"); List<ObjectNode> out = new ArrayList<>();
                for (JsonNode e : arr(api.get(endpoint(), Map.of("symbol", sym), Map.of("group", g)), "peers", id())) {
                    ObjectNode o = F.objectNode(); o.put("symbol", sym); o.put("peer_group", g); o.put("peer_symbol", e.asText()); out.add(o);
                }
                return out;
            }
        };
    }

    /** Corporate announcements, credit ratings, call transcripts, presentations share one row shape; ratings and presentations have their own tables. */
    static Dataset announcements(String id, String table, String source, String endpoint) {
        return new Datasets.Base(id, table, endpoint, "announced_on", true, NEEDS_SYMBOLS,
                key(ColType.TEXT, "source"), key(ColType.TEXT, "stock_symbol"), new ColumnDef("timestamp_unix", "timestamp_unix", ColType.BIGINT, true, true, 0), key(ColType.TEXT, "item_key"),
                text("nse_code"), text("bse_code"), text("category"), text("description"), text("announcement_date"), date("announced_on", "announced_on"), text("pdf_file_link"), text("pdf_file_link_hist")) {
            public List<Partition> plan(PlanContext ctx) {
                List<Partition> out = new ArrayList<>();
                for (String s : symbols(ctx)) out.addAll(windows(s + ":", ctx.from(), ctx.to(), ctx.windowDays(), Map.of("stock_symbol", s, "source", source)));
                return out;
            }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                String sym = p.scope().get("stock_symbol");
                JsonNode body = api.get(endpoint(), Map.of(), Map.of("symbol", sym, "from_date", p.from().toString(), "to_date", p.to().toString()));
                List<ObjectNode> out = new ArrayList<>();
                for (JsonNode e : arr(body, null, id())) {
                    ObjectNode o = copy(e, id()); o.put("source", source); o.put("stock_symbol", sym);
                    o.put("item_key", Normalizer.sha256(o.path("category").asText("") + "|" + o.path("description").asText("") + "|" + o.path("pdf_file_link").asText("")).substring(0, 16));
                    String d = o.path("announcement_date").asText(""); if (d.length() >= 10) o.put("announced_on", d.substring(0, 10));
                    out.add(o);
                }
                return Datasets.filterWindow(out, "announced_on", p);
            }
        };
    }

    /**
     * Announcements, credit ratings or presentations for ALL companies (no symbol parameter). FineEdge rejects windows where from_date is more than 7 days before to_date
     * (HTTP 400, verified live), so partitions are at most 7 calendar days, non-overlapping. ~2,700 rows/week, no truncation (verified: one 7-day call
     * equals the sum of seven 1-day calls). Writes the same table and keys as the per-company ANNOUNCEMENTS dataset, so the two never duplicate.
     */
    static Dataset allCompanies(String id, String table, String source, String endpoint) {
        return new Datasets.Base(id, table, endpoint, "announced_on", true, List.of(),
                key(ColType.TEXT, "source"), key(ColType.TEXT, "stock_symbol"), new ColumnDef("timestamp_unix", "timestamp_unix", ColType.BIGINT, true, true, 0), key(ColType.TEXT, "item_key"),
                text("nse_code"), text("bse_code"), text("category"), text("description"), text("announcement_date"), date("announced_on", "announced_on"), text("pdf_file_link"), text("pdf_file_link_hist")) {
            static final int MAX_WINDOW_DAYS = 7;
            public List<Partition> plan(PlanContext ctx) {
                return windows("", ctx.from(), ctx.to(), Math.min(ctx.windowDays(), MAX_WINDOW_DAYS), Map.of("source", source));
            }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                JsonNode body = api.get(endpoint(), Map.of(), Map.of("from_date", p.from().toString(), "to_date", p.to().toString()));
                List<ObjectNode> out = new ArrayList<>();
                for (JsonNode e : arr(body, null, id())) {
                    ObjectNode o = copy(e, id()); o.put("source", source);
                    o.put("item_key", Normalizer.sha256(o.path("category").asText("") + "|" + o.path("description").asText("") + "|" + o.path("pdf_file_link").asText("")).substring(0, 16));
                    String d = o.path("announcement_date").asText(""); if (d.length() >= 10) o.put("announced_on", d.substring(0, 10));
                    out.add(o);
                }
                return Datasets.filterWindow(out, "announced_on", p);
            }
        };
    }

    // ======================================================================================================== index / market-wide
    static Dataset indexValuation() {
        return new Datasets.Base("INDEX_VALUATION", "finedge_index_valuation_daily", "/api/v1/index/valuation/historical", "quote_date", true, List.of("INDEX_MASTER"),
                key(ColType.TEXT, "index_symbol"), keyDate("quote_date", "quote_date"), num("pe", 6), num("pb", 6), num("div_yield", 6)) {
            public List<Partition> plan(PlanContext ctx) {
                List<String> idx = new ArrayList<>(ctx.reference("finedge_index_master", "index_symbol"));
                if (idx.isEmpty()) throw new DependencyUnmetException("finedge_index_master is empty; run INDEX_MASTER first");
                Collections.sort(idx); List<Partition> out = new ArrayList<>();
                for (String s : idx) out.addAll(windows(s + ":", ctx.from(), ctx.to(), ctx.windowDays(), Map.of("index_symbol", s)));
                return out;
            }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                String sym = p.scope().get("index_symbol");
                JsonNode body = api.get(endpoint(), Map.of(), Map.of("index_symbol", sym, "from_date", p.from().toString(), "to_date", p.to().toString()));
                List<ObjectNode> out = new ArrayList<>();
                for (JsonNode e : arr(body, "rows", id())) { ObjectNode o = copy(e, id()); o.put("index_symbol", sym); out.add(o); }
                return Datasets.filterWindow(out, "quote_date", p);
            }
        };
    }

    static Dataset indexPriceReturns() {
        return new Datasets.Snapshot("INDEX_PRICE_RETURNS", "finedge_index_price_return", "/api/v1/index/price-returns",
                key(ColType.TEXT, "index_symbol"), keyDate("as_of_date", "as_of_date"), text("index_name"),
                num("ret_1m", "1M", 6), num("ret_3m", "3M", 6), num("ret_6m", "6M", 6), num("ret_1y", "1Y", 6), num("ret_3y", "3Y", 6), num("ret_5y", "5Y", 6), num("ret_7y", "7Y", 6), num("ret_10y", "10Y", 6),
                json("dates")) {
            @Override public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                List<ObjectNode> rows = super.fetch(api, p);
                List<ObjectNode> out = new ArrayList<>();
                for (ObjectNode r : rows) {
                    if (r.path("dates").isMissingNode() || r.path("dates").isNull()) continue;   // ~10 indexes are listed with a name only and no return data at all (verified live)
                    r.put("as_of_date", r.path("dates").path("last_date").asText("")); out.add(r);
                }
                return out;
            }
        };
    }

    static Dataset indexDailyFeed() {
        return new Datasets.Snapshot("INDEX_DAILY_FEED", "finedge_index_daily_feed", "/api/v1/index/market-price/daily-feed",
                key(ColType.TEXT, "index_symbol"), keyDate("quote_date", "quote_date"), text("index_name"), num("open_price", 6), num("high_price", 6), num("low_price", 6), num("close_price", 6),
                num("points_change", 6), num("change_pct", 6), num("turnover", 6), num("market_cap", 4), num("pe", 6), num("pb", 6), num("div_yield", 6), num("volume", 2)) {};
    }

    static Dataset stockSearch() {
        return new Datasets.Base("STOCK_SEARCH", "finedge_sector_member", "/api/v1/stock-search", null, false, List.of("COMPANY_PROFILE"),
                key(ColType.TEXT, "group_type"), key(ColType.TEXT, "group_value"), key(ColType.TEXT, "symbol")) {
            public List<Partition> plan(PlanContext ctx) {
                List<Partition> out = new ArrayList<>();
                for (String g : List.of("sector", "industry", "sub_industry", "macro_sector")) {
                    List<String> vals = new ArrayList<>(ctx.reference("finedge_company_profile", g)); Collections.sort(vals);
                    for (String v : vals) out.add(new Partition(g + ":" + v, Map.of("group_type", g, "group_value", v), null, null));
                }
                if (out.isEmpty()) throw new DependencyUnmetException("finedge_company_profile is empty; run COMPANY_PROFILE first");
                return out;
            }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                String g = p.scope().get("group_type"), v = p.scope().get("group_value"); List<ObjectNode> out = new ArrayList<>();
                for (JsonNode s : arr(api.get(endpoint(), Map.of(), Map.of("group", g, "value", v)), "symbols", id())) {
                    ObjectNode o = F.objectNode(); o.put("group_type", g); o.put("group_value", v); o.put("symbol", s.asText()); out.add(o);
                }
                return out;
            }
        };
    }

    // ======================================================================================================== built from spec (key not entitled)
    static Dataset ipoCalendar() {
        return new Datasets.Base("IPO_CALENDAR", "finedge_ipo_calendar", "/api/v1/ipo-calendar", "start_date", true, List.of(),
                key(ColType.TEXT, "symbol"), keyDate("start_date", "start_date"), text("company_name"), date("end_date", "end_date"), text("ipo_status"), text("issue_size"),
                text("price_range"), text("security_type"), text("subscription"), text("current_bids"), json("exchange")) {
            public List<Partition> plan(PlanContext ctx) { return windows("", ctx.from(), ctx.to(), ctx.windowDays(), Map.of()); }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                List<ObjectNode> out = new ArrayList<>();
                for (JsonNode e : arr(api.get(endpoint(), Map.of(), Map.of("from_date", p.from().toString(), "to_date", p.to().toString())), "data", id())) out.add(copy(e, id()));
                return Datasets.filterWindow(out, "start_date", p);
            }
        };
    }

    static Dataset resultsCalendar() {
        return new Datasets.Base("RESULTS_CALENDAR", "finedge_results_calendar", "/api/v1/results-calendar", "expected_result_date", true, List.of(),
                key(ColType.TEXT, "symbol"), keyDate("expected_result_date", "expected_result_date"), text("company_name")) {
            public List<Partition> plan(PlanContext ctx) { return windows("", ctx.from(), ctx.to(), ctx.windowDays(), Map.of()); }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                List<ObjectNode> out = new ArrayList<>();
                for (JsonNode e : arr(api.get(endpoint(), Map.of(), Map.of("from_date", p.from().toString(), "to_date", p.to().toString())), null, id())) out.add(copy(e, id()));
                return Datasets.filterWindow(out, "expected_result_date", p);
            }
        };
    }

    /** 'Which symbols/statements changed in the last N days' (max 7). Flattened to one row per symbol per statement group. */
    static Dataset dataRefresh() {
        return new Datasets.Base("DATA_REFRESH", "finedge_data_refresh", "/api/v1/refreshed-stocks", null, false, List.of(),
                key(ColType.TEXT, "symbol"), key(ColType.TEXT, "statement"), ts("last_updated_at", "last_updated_unix")) {
            public List<Partition> plan(PlanContext ctx) { return List.of(new Partition("ALL", Map.of(), null, null)); }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                List<ObjectNode> out = new ArrayList<>();
                for (JsonNode e : arr(api.get(endpoint(), Map.of(), Map.of("days", "7")), null, id()))
                    for (String st : List.of("balance-sheet", "cash-flow", "profit-loss", "quarterly", "shareholdings")) {
                        JsonNode u = e.path(st).path("last_updated_unix");
                        if (u.isMissingNode() || u.isNull()) continue;
                        ObjectNode o = F.objectNode(); o.put("symbol", e.path("symbol").asText()); o.put("statement", st); o.set("last_updated_unix", u); out.add(o);
                    }
                return out;
            }
            @Override public boolean rowAllowlist() { return true; }
            @Override public boolean allowlistMustAppear() { return false; }
            @Override public boolean reconcilable() { return false; }   // a rolling 'last N days' window, not a stable set
        };
    }

    static Dataset commodityList() {
        return new Datasets.Base("COMMODITY_LIST", "finedge_commodity", "/api/v1/commodity-list", null, false, List.of(),
                key(ColType.TEXT, "category"), new ColumnDef("code", "code", ColType.BIGINT, true, true, 0), text("name"), num("weight", 6)) {
            public List<Partition> plan(PlanContext ctx) {
                return List.of("monthly_index", "core_infra").stream().map(c -> new Partition(c, Map.of("category", c), null, null)).toList();
            }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                String c = p.scope().get("category"); List<ObjectNode> out = new ArrayList<>();
                for (JsonNode e : arr(api.get(endpoint(), Map.of(), Map.of("category", c)), null, id())) { ObjectNode o = copy(e, id()); o.put("category", c); out.add(o); }
                return out;
            }
        };
    }

    static Dataset commodityPrice() {
        return new Datasets.Base("COMMODITY_PRICE", "finedge_commodity_price", "/api/v1/commodity-price/{code}", null, false, List.of("COMMODITY_LIST"),
                new ColumnDef("code", "code", ColType.BIGINT, true, true, 0), key(ColType.TEXT, "date_header"), new ColumnDef("timestamp_value", "timestamp", ColType.BIGINT, false, false, 0), num("value", 6)) {
            public List<Partition> plan(PlanContext ctx) {
                List<String> codes = new ArrayList<>(ctx.reference("finedge_commodity", "code")); Collections.sort(codes);
                if (codes.isEmpty()) throw new DependencyUnmetException("finedge_commodity is empty; run COMMODITY_LIST first");
                return codes.stream().map(c -> new Partition(c, Map.of("code", c), null, null)).toList();
            }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                String c = p.scope().get("code"); List<ObjectNode> out = new ArrayList<>();
                for (JsonNode e : arr(api.get(endpoint(), Map.of("code", c), Map.of()), null, id())) { ObjectNode o = copy(e, id()); o.put("code", Long.parseLong(c)); out.add(o); }
                return out;
            }
        };
    }

    static Dataset commodityPctChange() {
        return new Datasets.Base("COMMODITY_PCT_CHANGE", "finedge_commodity_pct_change", "/api/v1/commodity-pct-change/{code}", null, false, List.of("COMMODITY_LIST"),
                new ColumnDef("code", "code", ColType.BIGINT, true, true, 0), new ColumnDef("change_index", "index", ColType.TEXT, true, true, 0), text("name"), text("change_pct")) {
            public List<Partition> plan(PlanContext ctx) {
                List<String> codes = new ArrayList<>(ctx.reference("finedge_commodity", "code")); Collections.sort(codes);
                if (codes.isEmpty()) throw new DependencyUnmetException("finedge_commodity is empty; run COMMODITY_LIST first");
                return codes.stream().map(c -> new Partition(c, Map.of("code", c), null, null)).toList();
            }
            public List<ObjectNode> fetch(ApiFetcher api, Partition p) {
                String c = p.scope().get("code"); JsonNode body = api.get(endpoint(), Map.of("code", c), Map.of()); List<ObjectNode> out = new ArrayList<>();
                for (JsonNode e : arr(body, "pct_changes", id())) { ObjectNode o = copy(e, id()); o.put("code", Long.parseLong(c)); o.put("name", body.path("name").asText(null)); out.add(o); }
                return out;
            }
        };
    }
}
