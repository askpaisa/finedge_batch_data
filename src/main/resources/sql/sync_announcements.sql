-- Copies new NSE (SME + main board) announcements from finedge_company_announcement into stock_corporate_announcement (fed by another pipeline).
-- A row is skipped when that table already has, for the same company (ISIN, so NSE and BSE rows both count), the same attachment file or the same
-- text, or when the other pipeline has any row for the company that day. Only announcements at least 2 days old are taken, so the other pipeline
-- loads first. Inserted rows carry seq_id 'FE-...'. Parameters: :fromDate, :toDate.
with f as (
  select f.stock_symbol, f.nse_code, f.announced_on d, f.category fe_category, f.description fe_text, f.pdf_file_link, f.timestamp_unix, f.item_key,
         lower(regexp_replace(coalesce(f.description,''),'[^a-zA-Z0-9]','','g')) txt,
         nullif(nullif(lower(regexp_replace(coalesce(f.pdf_file_link,''),'^.*(/|Pname=)','')),''),'-') fk
  from finedge_company_announcement f
  where f.source='ANNOUNCEMENT' and f.announced_on between :fromDate::date and least(:toDate::date, current_date - 2)),
m as (   -- NSE companies only (BSE-listed matches are excluded by design)
  select f.*, n.id sid, coalesce(n.isin,'id:'||n.id) co, case when n.series in ('SM','ST') then 'SME' else 'NSE main' end board
  from f join stock_master n on n.exchange='NSE' and n.symbol=f.nse_code),
t as materialized (   -- everything the target already holds for any company, NSE and BSE rows alike
  select coalesce(s.isin,'id:'||s.id) co, t.announcement_date d, coalesce(t.seq_id like 'FE-%', false) ours,
         lower(regexp_replace(coalesce(t.attachment_text,''),'[^a-zA-Z0-9]','','g')) txt,
         nullif(nullif(lower(regexp_replace(coalesce(t.attachment_file,''),'^.*(/|Pname=)','')),''),'-') fk
  from stock_corporate_announcement t join stock_master s on s.id=t.stock_id
  where t.announcement_date >= date '2025-11-23'),   -- always the full FineEdge period, whatever batch is being loaded
tk as (select distinct co, fk from t where fk is not null),                       -- same company + same attachment file
tx as (select distinct co, txt from t where length(txt) > 25 and not ours),                 -- same company + same text
th as (select distinct co, d from t where not ours),                              -- the other pipeline has something that day
new as (
  select m.* from m
  where not exists (select 1 from tk where tk.co=m.co and tk.fk=m.fk)
    and not exists (select 1 from tx where tx.co=m.co and tx.txt=m.txt)          -- strict: identical text on ANY date counts as already there
    and not exists (select 1 from th where th.co=m.co and th.d=m.d)),
one as (   -- collapse repeats inside FineEdge itself: one row per company + day + file (or text when there is no file)
  select distinct on (co, d, coalesce(fk, txt)) * from new order by co, d, coalesce(fk, txt), timestamp_unix, item_key),
cat as (   -- your category follows the subject line: take it from your own NSE rows
  select distinct on (subj) subj, category from (
    select lower(description) subj, category, count(*) n from stock_corporate_announcement
    where attachment_file ilike '%nsearchives%' and announcement_date >= current_date - 365 and category is not null group by 1,2) x
  order by subj, n desc),
rows as (
  select one.d announcement_date, one.sid stock_id, one.fe_category description, case when one.fk is null then '-' else one.pdf_file_link end attachment_file, one.fe_text attachment_text,
         'FE-' || one.timestamp_unix || '-' || one.item_key seq_id, one.d::timestamp sort_date, one.d::timestamp exch_disp_time,
         coalesce(cat.category,'Others') category, one.board, one.stock_symbol, cat.category is null category_unknown
  from one left join cat on cat.subj = lower(one.fe_category))
  insert into stock_corporate_announcement (announcement_date, stock_id, description, attachment_file, attachment_text, seq_id, sort_date, exch_disp_time,
                                            category, opensearch_processed, order_value_processed, ai_summary_processed)
  select announcement_date, stock_id, description, attachment_file, attachment_text, seq_id, sort_date, exch_disp_time,
         category, 'N', 'N', 'N' from rows
  on conflict (stock_id, announcement_date, seq_id) do nothing
