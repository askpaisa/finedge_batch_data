#!/usr/bin/env bash
# Backfill FineEdge corporate announcements for ALL companies into finedge_company_announcement.
# The service splits the range into 7-day windows (FineEdge rejects longer ones), respects the shared 150 calls/min budget,
# commits each window as it goes, and can be resumed if it stops. Re-running is safe (rows are upserted, never duplicated).
#
# Usage:  FINEDGE_URL=http://localhost:8080 FINEDGE_USER=admin FINEDGE_PASSWORD=... tools/backfill_announcements.sh [FROM] [TO]
#         FROM/TO are yyyy-mm-dd; default = the last 2 years up to today.
set -euo pipefail
URL="${FINEDGE_URL:-http://localhost:8080}"; USER_="${FINEDGE_USER:?set FINEDGE_USER}"; PASS="${FINEDGE_PASSWORD:?set FINEDGE_PASSWORD}"
TO="${2:-$(date +%F)}"
FROM="${1:-$(python3 -c "import datetime;t=datetime.date.fromisoformat('$TO');print(t.replace(year=t.year-2))")}"
api() { curl -sS -u "$USER_:$PASS" -H 'Content-Type: application/json' "$@"; }

echo "Backfilling corporate announcements (all companies) $FROM .. $TO in 7-day windows"
RESP=$(api -X POST "$URL/api/v1/finedge/jobs/ingest-announcements_all/backfill" -d "{\"fromDate\":\"$FROM\",\"toDate\":\"$TO\",\"mode\":\"BACKFILL\"}")
ID=$(printf '%s' "$RESP" | python3 -c "import sys,json;d=json.load(sys.stdin);print(d.get('executionId',''))" 2>/dev/null || true)
[ -n "$ID" ] || { echo "Could not start: $RESP"; exit 1; }
echo "Started execution $ID"

while true; do
  S=$(api "$URL/api/v1/finedge/executions/$ID")
  read -r STATUS LINE < <(printf '%s' "$S" | python3 -c "
import sys,json; d=json.load(sys.stdin)
cp={c['status']:c for c in d.get('checkpoints',[])}; done=cp.get('DONE',{}).get('partitions',0); rows=sum(int(c.get('records') or 0) for c in cp.values())
print(d['status'], f\"windows done={done}  rows committed={rows}\")")
  echo "  $STATUS  $LINE"
  case "$STATUS" in
    RUNNING) sleep 10 ;;
    COMPLETED) echo "Done."; exit 0 ;;
    *) echo "Execution ended $STATUS. It is queued for automatic retry; or resume now with:"
       echo "  curl -u USER:PASS -X POST $URL/api/v1/finedge/executions/$ID/restart"; exit 2 ;;
  esac
done
