-- Add members that joined an existing index (NSE stocks found in stock_master). Never creates an index or a stock; no duplicate active rows.
WITH fe AS (
  SELECT n.index_id, f.constituents
    FROM nifty_index_master n
    JOIN finedge_index_master f ON f.exchange = 'NSE'
     AND regexp_replace(replace(replace(upper(f.index_name), '&', 'AND'), 'INDEX', ''), '[^A-Z0-9]', '', 'g')
      IN (regexp_replace(replace(replace(upper(n.index_name), '&', 'AND'), 'INDEX', ''), '[^A-Z0-9]', '', 'g'),
          regexp_replace(replace(replace(upper(n.index_code), '&', 'AND'), 'INDEX', ''), '[^A-Z0-9]', '', 'g'))
   WHERE jsonb_typeof(f.constituents) = 'array' AND jsonb_array_length(f.constituents) > 0),
ok AS (
  SELECT fe.* FROM fe WHERE jsonb_array_length(fe.constituents) >=
        0.5 * (SELECT count(*) FROM index_stock_mapping m WHERE m.index_id = fe.index_id AND m.effective_to IS NULL))
INSERT INTO index_stock_mapping (index_id, stock_id, effective_from)
SELECT ok.index_id, s.id, CURRENT_DATE
  FROM ok
 CROSS JOIN LATERAL (SELECT DISTINCT value AS symbol FROM jsonb_array_elements_text(ok.constituents)) c
  JOIN stock_master s ON s.exchange = 'NSE' AND s.symbol = c.symbol
 WHERE NOT EXISTS (SELECT 1 FROM index_stock_mapping m WHERE m.index_id = ok.index_id AND m.stock_id = s.id AND m.effective_to IS NULL)
