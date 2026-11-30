#!/usr/bin/env python3
"""Generate V8__remaining_apis.sql: tables + catalog + dataset/job/schedule/dependency/reconciliation seeds for the other 37 standard operations."""
import pathlib
root = pathlib.Path(__file__).resolve().parent.parent
AUD = """    record_hash   TEXT NOT NULL,
    batch_run_id  BIGINT,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()"""
N = lambda s=6: f"NUMERIC(20,{s})"
tables = {  # name: (comment, columns, pk, extra_index)
 'finedge_company_profile': ('GET /api/v1/company-profile/{symbol}', ['symbol TEXT', 'nse_code TEXT', 'bse_code TEXT', 'name TEXT', 'sector TEXT', 'macro_sector TEXT', 'industry TEXT', 'sub_industry TEXT', 'description TEXT', 'website TEXT', 'market_cap NUMERIC(24,4)'], 'symbol', None),
 'finedge_dividend': ('GET /api/v1/dividend/{symbol}', ['symbol TEXT NOT NULL', 'ex_date DATE NOT NULL', 'subject TEXT NOT NULL', 'dividend_type TEXT', f'amount {N()}', f'adj_amount {N()}'], 'symbol, ex_date, subject', None),
 'finedge_company_report': ('GET /api/v1/company-reports/{symbol}', ['symbol TEXT NOT NULL', 'period TEXT NOT NULL', 'report_year BIGINT NOT NULL', 'to_date DATE NOT NULL', 'bse_url TEXT', 'nse_url TEXT'], 'symbol, period, report_year, to_date', None),
 'finedge_price_ratio_daily': ('GET /api/v1/daily-price-ratios/{symbol}', ['symbol TEXT NOT NULL', 'statement_type TEXT NOT NULL', 'quote_date DATE NOT NULL'] + [f'{c} {N()}' for c in ('pe', 'pb', 'ptb', 'ps', 'pfcf')], 'symbol, statement_type, quote_date', 'quote_date'),
 'finedge_daily_quote_v1': ('GET /api/v1/daily-quotes/{symbol}', ['symbol TEXT NOT NULL', 'quote_date DATE NOT NULL'] + [f'{c} {N()}' for c in ('open_price', 'high_price', 'low_price', 'close_price')] + ['volume BIGINT'], 'symbol, quote_date', 'quote_date'),
 'finedge_live_quote': ('GET /api/v1/quote and /api/v2/quote (point-in-time snapshots)', ['symbol TEXT NOT NULL', 'source TEXT NOT NULL', 'trade_time TIMESTAMPTZ NOT NULL', 'change_text TEXT'] + [f'{c} {N()}' for c in ('current_price', 'open_price', 'high_price', 'low_price', 'high52', 'low52')] + ['market_cap NUMERIC(24,4)', 'shares BIGINT', 'volume BIGINT'], 'symbol, source, trade_time', None),
 'finedge_peer': ('GET /api/v1/peers/{symbol}', ['symbol TEXT NOT NULL', 'peer_group TEXT NOT NULL', 'peer_symbol TEXT NOT NULL'], 'symbol, peer_group, peer_symbol', None),
 'finedge_company_announcement': ('corp-announcements, credit-ratings, investor-call-transcripts, investor-presentations', ['source TEXT NOT NULL', 'stock_symbol TEXT NOT NULL', 'timestamp_unix BIGINT NOT NULL', 'item_key TEXT NOT NULL', 'nse_code TEXT', 'bse_code TEXT', 'category TEXT', 'description TEXT', 'announcement_date TEXT', 'announced_on DATE', 'pdf_file_link TEXT', 'pdf_file_link_hist TEXT', 'announced_at TIMESTAMPTZ GENERATED ALWAYS AS (to_timestamp(timestamp_unix)) STORED'], 'source, stock_symbol, timestamp_unix, item_key', 'announced_on'),
 'finedge_index_valuation_daily': ('GET /api/v1/index/valuation/historical', ['index_symbol TEXT NOT NULL', 'quote_date DATE NOT NULL'] + [f'{c} {N()}' for c in ('pe', 'pb', 'div_yield')], 'index_symbol, quote_date', 'quote_date'),
 'finedge_index_price_return': ('GET /api/v1/index/price-returns', ['index_symbol TEXT NOT NULL', 'as_of_date DATE NOT NULL', 'index_name TEXT'] + [f'ret_{c} {N()}' for c in ('1m', '3m', '6m', '1y', '3y', '5y', '7y', '10y')] + ['dates JSONB'], 'index_symbol, as_of_date', None),
 'finedge_index_daily_feed': ('GET /api/v1/index/market-price/daily-feed', ['index_symbol TEXT NOT NULL', 'quote_date DATE NOT NULL', 'index_name TEXT'] + [f'{c} {N()}' for c in ('open_price', 'high_price', 'low_price', 'close_price', 'points_change', 'change_pct', 'turnover')] + ['market_cap NUMERIC(24,4)'] + [f'{c} {N()}' for c in ('pe', 'pb', 'div_yield')] + ['volume NUMERIC(24,2)'], 'index_symbol, quote_date', None),
 'finedge_sector_member': ('GET /api/v1/stock-search', ['group_type TEXT NOT NULL', 'group_value TEXT NOT NULL', 'symbol TEXT NOT NULL'], 'group_type, group_value, symbol', None),
 'finedge_company_document': ('Deep per-company documents as canonical JSONB: financials, basic-financials, financial-metrics, ratios, annual-price-ratios, segment-revenue, notes, 7 shareholding views, split/bonus/rights', ['symbol TEXT NOT NULL', 'dataset_id TEXT NOT NULL', 'variant TEXT NOT NULL', 'doc_key TEXT NOT NULL', 'payload JSONB NOT NULL'], 'symbol, dataset_id, variant, doc_key', None),
 'finedge_ipo_calendar': ('GET /api/v1/ipo-calendar (not entitled to the current key; built from the spec)', ['symbol TEXT NOT NULL', 'start_date DATE NOT NULL', 'company_name TEXT', 'end_date DATE', 'ipo_status TEXT', 'issue_size TEXT', 'price_range TEXT', 'security_type TEXT', 'subscription TEXT', 'current_bids TEXT', 'exchange JSONB'], 'symbol, start_date', 'start_date'),
 'finedge_results_calendar': ('GET /api/v1/results-calendar (not entitled; from the spec)', ['symbol TEXT NOT NULL', 'expected_result_date DATE NOT NULL', 'company_name TEXT'], 'symbol, expected_result_date', 'expected_result_date'),
 'finedge_data_refresh': ('GET /api/v1/refreshed-stocks (not entitled; from the spec)', ['symbol TEXT NOT NULL', 'statement TEXT NOT NULL', 'last_updated_at TIMESTAMPTZ'], 'symbol, statement', None),
 'finedge_commodity': ('GET /api/v1/commodity-list (not entitled; from the spec)', ['category TEXT NOT NULL', 'code BIGINT NOT NULL', 'name TEXT', f'weight {N()}'], 'category, code', None),
 'finedge_commodity_price': ('GET /api/v1/commodity-price/{code} (not entitled; from the spec)', ['code BIGINT NOT NULL', 'date_header TEXT NOT NULL', 'timestamp_value BIGINT', f'value {N()}'], 'code, date_header', None),
 'finedge_commodity_pct_change': ('GET /api/v1/commodity-pct-change/{code} (not entitled; from the spec)', ['code BIGINT NOT NULL', 'change_index TEXT NOT NULL', 'name TEXT', 'change_pct TEXT'], 'code, change_index', None),
}
out = ["-- GENERATED by tools/gen_v8.py. The remaining 37 standard FineEdge operations: tables, catalog, datasets, jobs, schedules, dependencies, reconciliation config."]
for t, (cm, cols, pk, idx) in tables.items():
    out.append(f"CREATE TABLE {t} (   -- {cm}")
    out.append(",\n".join("    " + c for c in cols) + ",")
    out.append(AUD + ",")
    out.append(f"    CONSTRAINT {t}_pk PRIMARY KEY ({pk})\n);")
    if idx: out.append(f"CREATE INDEX {t}_{idx}_idx ON {t} ({idx});")
out.append("CREATE INDEX finedge_company_document_ds_idx ON finedge_company_document (dataset_id, symbol);")

# id, table, catalog endpoint, mode, cron, ranged, window, enabled, scoped, detect_extra, recon_window, stale_h, deps, business key, freq, recon method, live?
D = [
 ('COMPANY_PROFILE','finedge_company_profile','/api/v1/company-profile/{symbol}','FULL','0 30 7 ? * MON',0,30,1,1,0,30,240,['STOCK_SYMBOLS'],'symbol','Weekly','Per-symbol snapshot compare',1),
 ('DIVIDENDS','finedge_dividend','/api/v1/dividend/{symbol}','FULL','0 30 20 * * ?',0,30,1,1,1,30,72,['STOCK_SYMBOLS'],'symbol+ex_date+subject','Daily after market close','Per-symbol full-list compare',1),
 ('COMPANY_REPORTS','finedge_company_report','/api/v1/company-reports/{symbol}','FULL','0 40 7 ? * MON',0,30,1,1,1,30,240,['STOCK_SYMBOLS'],'symbol+period+year+to_date','Weekly','Per-symbol full-list compare',1),
 ('CORP_ACTION_EVENT','finedge_company_document','/api/v1/corporate-actions/{corp_action}/{symbol}','FULL','0 50 7 ? * MON',0,30,1,1,1,30,240,['STOCK_SYMBOLS'],'symbol+action type+date+action','Weekly','Per-symbol/type full-list compare',1),
 ('PEERS','finedge_peer','/api/v1/peers/{symbol}','FULL','0 0 8 ? * MON',0,30,1,1,1,30,240,['STOCK_SYMBOLS'],'symbol+group+peer','Weekly','Per-symbol/group full-list compare',1),
 ('DAILY_PRICE_RATIOS','finedge_price_ratio_daily','/api/v1/daily-price-ratios/{symbol}','INCREMENTAL','0 0 23 * * ?',1,365,1,1,0,30,72,['STOCK_SYMBOLS'],'symbol+statement_type+quote_date','Daily after market close','Per-symbol/year date-range compare',1),
 ('DAILY_QUOTES_V1','finedge_daily_quote_v1','/api/v1/daily-quotes/{symbol}','INCREMENTAL','0 45 22 * * ?',1,365,1,1,0,30,72,['STOCK_SYMBOLS'],'symbol+quote_date','Daily after market close','Per-symbol/year date-range compare',1),
 ('LIVE_QUOTE_V1','finedge_live_quote','/api/v1/quote','FULL','0 0/15 9-15 ? * MON-FRI',0,30,1,1,0,30,24,['STOCK_SYMBOLS'],'symbol+source+trade_time','Every 15 min in market hours','Not reconcilable (point-in-time)',1),
 ('LIVE_QUOTE_V2','finedge_live_quote','/api/v2/quote','FULL','0 5/15 9-15 ? * MON-FRI',0,30,1,1,0,30,24,['STOCK_SYMBOLS'],'symbol+source+trade_time','Every 15 min in market hours','Not reconcilable (point-in-time)',1),
 ('ANNOUNCEMENTS','finedge_company_announcement','/api/v1/corp-announcements','INCREMENTAL','0 0 21 * * ?',1,365,1,1,0,90,72,['STOCK_SYMBOLS'],'source+symbol+timestamp+content hash','Daily','Per-symbol date-range compare',1),
 ('CREDIT_RATINGS','finedge_company_announcement','/api/v1/credit-ratings','INCREMENTAL','0 5 21 * * ?',1,365,1,1,0,90,72,['STOCK_SYMBOLS'],'source+symbol+timestamp+content hash','Daily','Per-symbol date-range compare',1),
 ('INVESTOR_TRANSCRIPTS','finedge_company_announcement','/api/v1/investor-call-transcripts','INCREMENTAL','0 10 21 * * ?',1,365,1,1,0,90,72,['STOCK_SYMBOLS'],'source+symbol+timestamp+content hash','Daily','Per-symbol date-range compare',1),
 ('INVESTOR_PRESENTATIONS','finedge_company_announcement','/api/v1/investor-presentations','INCREMENTAL','0 15 21 * * ?',1,365,1,1,0,90,72,['STOCK_SYMBOLS'],'source+symbol+timestamp+content hash','Daily','Per-symbol date-range compare',1),
 ('FINANCIALS','finedge_company_document','/api/v1/financials/{symbol}','FULL','0 15 23 * * ?',0,30,1,1,1,30,72,['STOCK_SYMBOLS'],'symbol+type|code|period+period_end','Daily','Per-symbol/variant full-document compare',1),
 ('BASIC_FINANCIALS','finedge_company_document','/api/v1/basic-financials/{symbol}','FULL','0 20 23 * * ?',0,30,1,1,1,30,72,['STOCK_SYMBOLS'],'symbol+type|code+header','Daily','Per-symbol/variant full-document compare',1),
 ('FINANCIAL_METRICS','finedge_company_document','/api/v1/financial-metrics/{symbol}','FULL','0 25 23 * * ?',0,30,1,1,1,30,72,['STOCK_SYMBOLS'],'symbol+type|ratio_type','Daily','Per-symbol/variant full-document compare',1),
 ('RATIOS','finedge_company_document','/api/v1/ratios/{symbol}','FULL','0 30 23 * * ?',0,30,1,1,1,30,72,['STOCK_SYMBOLS'],'symbol+type|ratio_type+header','Daily','Per-symbol/variant full-document compare',1),
 ('ANNUAL_PRICE_RATIOS','finedge_company_document','/api/v1/annual-price-ratios/{symbol}','FULL','0 35 23 * * ?',0,30,1,1,1,30,72,['STOCK_SYMBOLS'],'symbol+type+header','Daily','Per-symbol/variant full-document compare',1),
 ('SEGMENT_REVENUE','finedge_company_document','/api/v1/segment-revenue/{symbol}','FULL','0 40 23 * * ?',0,30,1,1,1,30,72,['STOCK_SYMBOLS'],'symbol+type|code|period+header','Daily','Per-symbol/variant full-document compare',1),
 ('NOTES','finedge_company_document','/api/v1/notes/{symbol}','FULL','0 45 23 * * ?',0,30,1,1,1,30,72,['STOCK_SYMBOLS'],'symbol+type|period+period_end','Daily','Per-symbol/variant full-document compare',1),
 ('SH_PATTERN','finedge_company_document','/api/v1/shareholdings/pattern/{symbol}','FULL','0 10 0 * * ?',0,30,1,1,1,30,72,['STOCK_SYMBOLS'],'symbol+period','Daily','Per-symbol/period full-document compare',1),
 ('SH_SUMMARY','finedge_company_document','/api/v1/shareholdings/summary/{symbol}','FULL','0 15 0 * * ?',0,30,1,1,1,30,72,['STOCK_SYMBOLS'],'symbol+period+header','Daily','Per-symbol/period full-document compare',1),
 ('SH_DISTRIBUTION','finedge_company_document','/api/v1/shareholdings/distribution/{symbol}','FULL','0 20 0 * * ?',0,30,1,1,1,30,72,['STOCK_SYMBOLS'],'symbol+period+date_header','Daily','Per-symbol/period full-document compare',1),
 ('SH_OWNERSHIP_CURRENT','finedge_company_document','/api/v1/shareholdings/ownership-current/{symbol}','FULL','0 25 0 * * ?',0,30,1,1,1,30,72,['STOCK_SYMBOLS'],'symbol+sh_index+shareholder','Daily','Per-symbol full-list compare',1),
 ('SH_OWNERSHIP_HISTORY','finedge_company_document','/api/v1/shareholdings/ownership-history/{symbol}','FULL','0 30 0 * * ?',0,30,1,1,1,30,72,['STOCK_SYMBOLS'],'symbol+period+header','Daily','Per-symbol/period full-document compare',1),
 ('SH_BENEFICIAL_OWNERS','finedge_company_document','/api/v1/shareholdings/beneficial-owners/{symbol}','FULL','0 35 0 * * ?',0,30,1,1,1,30,72,['STOCK_SYMBOLS'],'symbol+period+header','Daily','Per-symbol/period full-document compare',1),
 ('SH_DECLARATION','finedge_company_document','/api/v1/shareholdings/declaration/{symbol}','FULL','0 40 0 * * ?',0,30,1,1,1,30,72,['STOCK_SYMBOLS'],'symbol+period+header','Daily','Per-symbol/period full-document compare',1),
 ('INDEX_VALUATION','finedge_index_valuation_daily','/api/v1/index/valuation/historical','INCREMENTAL','0 10 22 * * ?',1,365,0,0,0,30,72,['INDEX_MASTER'],'index_symbol+quote_date','Daily after market close','Per-index date-range compare',1),
 ('INDEX_PRICE_RETURNS','finedge_index_price_return','/api/v1/index/price-returns','FULL','0 40 22 * * ?',0,30,0,0,0,30,72,[],'index_symbol+as_of_date','Daily after market close','Snapshot compare (latest as-of only)',1),
 ('INDEX_DAILY_FEED','finedge_index_daily_feed','/api/v1/index/market-price/daily-feed','FULL','0 50 22 * * ?',0,30,0,0,0,30,72,[],'index_symbol+quote_date','Daily after market close','Snapshot compare (latest day only)',1),
 ('STOCK_SEARCH','finedge_sector_member','/api/v1/stock-search','FULL','0 10 8 ? * MON',0,30,0,0,1,30,240,['COMPANY_PROFILE'],'group+value+symbol','Weekly','Per-group full-list compare',1),
 ('IPO_CALENDAR','finedge_ipo_calendar','/api/v1/ipo-calendar','INCREMENTAL','0 0 9 * * ?',1,90,0,0,0,30,72,[],'symbol+start_date','Daily','Date-range compare',0),
 ('RESULTS_CALENDAR','finedge_results_calendar','/api/v1/results-calendar','INCREMENTAL','0 5 9 * * ?',1,90,0,0,0,30,72,[],'symbol+expected_result_date','Daily','Date-range compare',0),
 ('DATA_REFRESH','finedge_data_refresh','/api/v1/refreshed-stocks','FULL','0 0 6 * * ?',0,30,0,0,0,30,72,[],'symbol+statement','Daily','Not reconcilable (rolling window)',0),
 ('COMMODITY_LIST','finedge_commodity','/api/v1/commodity-list','FULL','0 20 8 ? * MON',0,30,0,0,1,30,240,[],'category+code','Weekly','Snapshot compare',0),
 ('COMMODITY_PRICE','finedge_commodity_price','/api/v1/commodity-price/{code}','FULL','0 30 8 ? * MON',0,30,0,0,1,30,240,['COMMODITY_LIST'],'code+date_header','Weekly','Per-code full-list compare',0),
 ('COMMODITY_PCT_CHANGE','finedge_commodity_pct_change','/api/v1/commodity-pct-change/{code}','FULL','0 40 8 ? * MON',0,30,0,0,1,30,240,['COMMODITY_LIST'],'code+period index','Weekly','Per-code full-list compare',0),
]
assert len(D) == 37, len(D)
ALLOW = "'ITC,RELIANCE,HDFCBANK'"
q = lambda s: "'" + s.replace("'", "''") + "'"
out.append("\n-- datasets")
out.append("INSERT INTO finedge_dataset_config (dataset_id, description, target_table, endpoint_path, enabled, history_start_date, lookback_days, window_days, stale_after_hours, symbol_allowlist) VALUES")
out.append(",\n".join(f"({q(d[0])}, {q(d[0].replace('_',' ').title())}, {q(d[1])}, {q(d[2])}, {'TRUE' if d[7] else 'FALSE'}, {q('2018-01-01') if d[5] else 'NULL'}, {7 if d[5] else 0}, {d[6]}, {d[11]}, {ALLOW if d[8] else 'NULL'})" for d in D) + ";")
deps = [(d[0], x, 'Partitions are derived from reference data loaded by ' + x) for d in D for x in d[12]]
out.append("INSERT INTO finedge_job_dependency (dataset_id, depends_on_dataset_id, reason) VALUES\n" + ",\n".join(f"({q(a)}, {q(b)}, {q(r)})" for a, b, r in deps) + ";")
out.append("INSERT INTO finedge_job_config (job_id, dataset_id, job_type, default_mode, priority) VALUES\n" + ",\n".join(
    [f"({q('ingest-' + d[0].lower())}, {q(d[0])}, 'INGESTION', {q(d[3])}, 6)" for d in D] + [f"({q('reconcile-' + d[0].lower())}, {q(d[0])}, 'RECONCILIATION', 'RECONCILE', 3)" for d in D]) + ";")
sched = [f"({q('ingest-' + d[0].lower())}, {q(d[4])}, {q(d[3])})" for d in D]
for i, d in enumerate(D):
    m = (i * 5) % 60; h = 4 + (i * 5) // 60
    sched.append(f"({q('reconcile-' + d[0].lower())}, {q(f'0 {m} {h} ? * SUN')}, 'RECONCILE')")
out.append("INSERT INTO finedge_job_schedule (job_id, cron_expression, mode) VALUES\n" + ",\n".join(sched) + ";")
out.append("INSERT INTO finedge_reconciliation_config (dataset_id, window_days, detect_extra_records, enabled) VALUES\n" + ",\n".join(
    f"({q(d[0])}, {d[10]}, {'TRUE' if d[9] else 'FALSE'}, {'FALSE' if 'Not reconcilable' in d[15] else 'TRUE'})" for d in D) + ";")
out.append("\n-- catalog: link each operation to its dataset")
for d in D:
    st = 'INTEGRATED' if d[16] else 'BUILT_NOT_ENTITLED'
    note = "" if d[16] else ", notes = 'Built from the published OpenAPI schema only: the current API key is not entitled to this endpoint (HTTP 401 ER013/ER017), so it is unverified against live data.'"
    out.append(f"UPDATE finedge_api_catalog SET dataset_id={q(d[0])}, integration_status={q(st)}, target_table={q(d[1])}, business_key={q(d[13])}, suggested_frequency={q(d[14])}, reconciliation_method={q(d[15])}, dependencies={q(','.join(d[12])) if d[12] else 'NULL'}{note} WHERE http_method='GET' AND endpoint_path={q(d[2])} AND dataset_id IS NULL;")
(root / 'src/main/resources/db/migration/V8__remaining_apis.sql').write_text("\n".join(out) + "\n")
print('written', len(D), 'datasets', len(tables), 'tables')
