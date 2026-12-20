-- Delete members that left an index. Only for indexes that ALREADY exist in nifty_index_master.
-- An index is left alone if FineEdge's list is missing, empty, or less than half the current size (a truncated response must not empty an index).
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
DELETE FROM index_stock_mapping m
 USING ok, stock_master s
 WHERE m.index_id = ok.index_id AND m.effective_to IS NULL AND s.id = m.stock_id AND s.exchange = 'NSE'
   AND NOT jsonb_exists(ok.constituents, s.symbol)
