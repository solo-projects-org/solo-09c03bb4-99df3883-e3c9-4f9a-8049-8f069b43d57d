#!/usr/bin/env python3
"""End-to-end demo against a running service.

Scenario required by the brief:
  1. read the first page from the old warehouse;
  2. migrate + publish a later serial interval to the lakehouse;
  3. clean the old copies of that interval (without draining the cursor);
  4. continue from the original cursor and compare with the old-warehouse CSV
     reference: no duplicate, no missing row, no amount change.

Usage: python tools/demo_flow.py [base_url]
"""
from __future__ import annotations

import csv
import json
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
BIZ = "2026-11-30"
STORE = "S001"
SAMPLE = Path(__file__).resolve().parents[1] / "data" / "old_warehouse.csv"


def call(method: str, path: str, body=None, params=None):
    url = BASE + path
    if params:
        url += "?" + urllib.parse.urlencode(params)
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method, headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


def reference():
    rows = []
    with open(SAMPLE, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if r["biz_date"] != BIZ or r["store_status"] != "closed":
                continue
            if r["store_code"] != STORE:
                continue
            rows.append((int(r["seq_no"]), int(r["amount_cents"])))
    return sorted(rows)


def get_page(cursor, size=6):
    params = {"biz_date": BIZ, "store_code": STORE, "page_size": size}
    if cursor:
        params["cursor"] = cursor
    status, body = call("GET", "/api/v1/settlements", params=params)
    assert status == 200, body
    return body


def walk(cursor, size=6):
    out = []
    while True:
        body = get_page(cursor, size)
        out.extend((i["seq_no"], i["amount_cents"], i["source"]) for i in body["items"])
        if not body["page"]["has_more"]:
            return out
        cursor = body["page"]["next_cursor"]


def lake_delivery(start: int, end: int):
    """Rows delivered by the lakehouse for a closed serial interval.

    The demo has no lake storage, so it builds the copy from the same
    old-warehouse CSV.  In production this payload comes from the lakehouse and
    the service still verifies it row by row.
    """
    return [
        {"seq_no": seq, "amount_cents": amt}
        for seq, amt in reference()
        if start <= seq <= end
    ]


def main() -> int:
    print("== 1. first page from the old warehouse")
    first = get_page(None)
    print(json.dumps(first, ensure_ascii=False, indent=2))
    cursor = first["page"]["next_cursor"]

    print("\n== 2. lakehouse delivers 21..40, verified then published")
    status, created = call(
        "POST",
        "/api/v1/migration/batches",
        {
            "biz_date": BIZ,
            "store_code": STORE,
            "seq_start": 21,
            "seq_end": 40,
            "rows": lake_delivery(21, 40),
        },
    )
    print(status, json.dumps(created, ensure_ascii=False))
    assert status == 201 and created["state"] == "verified"
    status, published = call("POST", f"/api/v1/migration/batches/{created['id']}/publish")
    print(status, json.dumps(published, ensure_ascii=False))

    print("\n== 2b. a mismatched delivery is rejected and stays on the old warehouse")
    bad = lake_delivery(11, 20)
    bad[0]["amount_cents"] += 1
    status, rejected = call(
        "POST",
        "/api/v1/migration/batches",
        {"biz_date": BIZ, "store_code": STORE, "seq_start": 11, "seq_end": 20, "rows": bad},
    )
    print(status, json.dumps(rejected, ensure_ascii=False))
    assert status == 201 and rejected["state"] == "mismatch"

    print("\n== 3. clean old copies of the published interval")
    status, cleaned = call("POST", "/api/v1/migration/cleanup", {"biz_date": BIZ})
    print(status, json.dumps(cleaned, ensure_ascii=False))

    print("\n== 4. continue from the ORIGINAL cursor")
    rest = walk(cursor)
    combined = [(i["seq_no"], i["amount_cents"]) for i in first["items"]] + [
        (seq, amt) for seq, amt, _ in rest
    ]
    sources = {src for _, _, src in rest}
    print("continued sources:", sorted(sources))
    print("pages sampled:", rest[:3], "...")

    ref = reference()
    ok = combined == ref
    print(f"\nrows served={len(combined)} reference={len(ref)} identical={ok}")
    dupes = len(combined) - len({s for s, _ in combined})
    print(f"duplicate serials={dupes}")
    if not ok:
        missing = sorted(set(ref) - set(combined))
        extra = sorted(set(combined) - set(ref))
        print("missing:", missing[:10])
        print("extra:", extra[:10])
        return 1
    print("OK: 游标续读跨两仓无重无漏、金额不变")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
