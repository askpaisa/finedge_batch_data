-- Scope restriction (owner instruction, 2026-11-06): only ITC, RELIANCE and HDFCBANK are to be used.
-- The FineEdge key is entitled to a handful of sample companies only (any other symbol answers 401 ER0012), so company-level
-- data is limited to an explicit allowlist, and datasets that are not scoped to those companies are disabled.
ALTER TABLE finedge_dataset_config ADD COLUMN symbol_allowlist TEXT;   -- comma separated; NULL/empty = no restriction

UPDATE finedge_dataset_config SET symbol_allowlist = 'ITC,RELIANCE,HDFCBANK' WHERE dataset_id IN ('STOCK_SYMBOLS', 'DAILY_QUOTES');
UPDATE finedge_dataset_config SET enabled = FALSE
 WHERE dataset_id IN ('CORPORATE_ACTIONS', 'SYMBOL_CHANGES', 'NAME_CHANGES', 'INDEX_MASTER', 'INDEX_PRICES');   -- all-market feeds / index data: not scoped to the three companies
