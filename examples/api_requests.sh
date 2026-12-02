#!/usr/bin/env bash
# Example requests against `docker compose up`.  Requires curl + python3 (for
# URL encoding / JSON reading only; no jq dependency).
set -euo pipefail
BASE="${1:-http://127.0.0.1:8000}"
BIZ="${BIZ:-2026-11-30}"
STORE="${STORE:-S001}"

echo "== health"
curl -s "$BASE/healthz"; echo

echo "== page 1 (old warehouse), page_size=6"
curl -s "$BASE/api/v1/settlements?biz_date=$BIZ&store_code=$STORE&page_size=6" | tee /tmp/page1.json
echo
CURSOR=$(python3 -c 'import json;print(json.load(open("/tmp/page1.json"))["page"]["next_cursor"])')

echo "== page 2 from the same cursor"
curl -s "$BASE/api/v1/settlements?biz_date=$BIZ&store_code=$STORE&page_size=6&cursor=$CURSOR"; echo

echo "== lakehouse delivers serials 21..40 (copy built from the sample)"
python3 - "$BIZ" "$STORE" > /tmp/batch.json <<'PY'
import csv, json, sys
biz, store = sys.argv[1], sys.argv[2]
rows = [
    {"seq_no": int(r["seq_no"]), "amount_cents": int(r["amount_cents"])}
    for r in csv.DictReader(open("data/old_warehouse.csv", newline="", encoding="utf-8"))
    if r["biz_date"] == biz and r["store_code"] == store
    and r["store_status"] == "closed" and 21 <= int(r["seq_no"]) <= 40
]
print(json.dumps({"biz_date": biz, "store_code": store,
                  "seq_start": 21, "seq_end": 40, "rows": rows}))
PY
curl -s -X POST "$BASE/api/v1/migration/batches" \
  -H 'Content-Type: application/json' -d @/tmp/batch.json; echo

echo "== publish the verified batch (id=1); response header shows cached/rechecked"
curl -sS -D /tmp/publish_headers.txt -o /tmp/publish.json \
  -X POST "$BASE/api/v1/migration/batches/1/publish"
cat /tmp/publish.json; echo
grep -i '^X-Migration-Publish' /tmp/publish_headers.txt || true

echo "== clean old copies of all published ranges for the day"
curl -s -X POST "$BASE/api/v1/migration/cleanup" \
  -H 'Content-Type: application/json' -d "{\"biz_date\":\"$BIZ\"}"; echo

echo "== continue from the ORIGINAL page-1 cursor, page_size=20: one page now"
echo "   spans old-warehouse rows and lakehouse rows (source flips at serial 21)"
curl -s "$BASE/api/v1/settlements?biz_date=$BIZ&store_code=$STORE&page_size=20&cursor=$CURSOR"; echo

echo "== batch states"
curl -s "$BASE/api/v1/migration/batches?biz_date=$BIZ&store_code=$STORE"; echo
