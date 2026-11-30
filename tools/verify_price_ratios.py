#!/usr/bin/env python3
"""Independent check of DAILY_PRICE_RATIOS: counts rows straight from the FineEdge API, using none of the service's code.
Usage:  set -a; source .env; set +a; python3 -I tools/verify_price_ratios.py [FROM_YEAR]
Compare the printed total with:  SELECT count(*) FROM finedge_price_ratio_daily;"""
import os, sys, json, time, urllib.request, urllib.parse
KEY = os.environ['FINEDGE_API_KEY']; BASE = 'https://data.finedgeapi.com'
SYMBOLS = ['ITC', 'RELIANCE', 'HDFCBANK']; TYPES = ['s', 'c']      # standalone / consolidated
y0 = int(sys.argv[1]) if len(sys.argv) > 1 else 2018; y1 = time.gmtime().tm_year
total = 0; seen = set(); dup = 0
for sym in SYMBOLS:
    for t in TYPES:
        n = 0
        for y in range(y0, y1 + 1):
            q = urllib.parse.urlencode({'statement_type': t, 'from': y, 'to': y, 'token': KEY})
            rows = json.loads(urllib.request.urlopen(f'{BASE}/api/v1/daily-price-ratios/{sym}?{q}', timeout=60).read())['price_ratios']
            for r in rows:
                k = (sym, t, r['quote_date'])
                if k in seen: dup += 1
                seen.add(k); n += 1
            time.sleep(0.3)
        print(f'{sym:9s} {t}  rows returned: {n}')
        total += n
print(f'\nrows returned by API: {total}   distinct (symbol, type, date): {len(seen)}   duplicate keys: {dup}')
