#!/usr/bin/env python3
"""Publish-API optimisation demo: cached conclusion vs. forced re-check.

Drives a running settlement service through the exact scenarios from the
publish optimisation brief:

  1. A freshly checked interval is published -> the service skips both
     warehouse detail reads and adopts the recorded conclusion
     (response header ``X-Migration-Publish-Check: cached``).
  2. Neighbouring ranges are published and their old copies cleaned; the
     untouched interval still publishes on the cached path (key-scoped change
     journal).
  3. An operator's direct SQLite correction races the publish under the write
     lock; the service detects it, re-checks with the original criteria,
     records the first mismatch and keeps serving the segment from the old
     warehouse.  After the correction is repaired and re-verified, publish
     takes the cached path again.
  4. A legacy batch whose check predates the change basis
     (``basis_log_seq IS NULL``, as left by the previous release on the
     persisted SQLite volume) is published via the original full re-check
     (``X-Migration-Publish-Check: rechecked`` / ``basis_missing``).

HTTP only needs the standard library.  Scenarios 3 and 4 additionally need
direct access to the SQLite file (``--db``):

    # local uvicorn run (see README)
    python tools/demo_publish_skip.py http://127.0.0.1:8000 \
        --db /tmp/settlement-trial/settlement.db

    # inside the docker compose stack (tools/ is copied into the image)
    docker compose exec settlement-api \
        python tools/demo_publish_skip.py http://127.0.0.1:8000 \
        --db /data/settlement.db

Without ``--db`` the HTTP-level cached/neighbour scenarios still run; the
direct-SQL scenarios are reported as skipped.  Assumes a freshly seeded
database (the demo is not idempotent against a library that already holds
these ranges; recreate the volume/file for a repeat run).
"""
from __future__ import annotations

import argparse
import csv
import json
import sqlite3
import sys
import threading
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

BIZ = "2026-11-30"
STORE = "S001"
STORE2 = "S002"
SAMPLE = Path(__file__).resolve().parents[1] / "data" / "old_warehouse.csv"

OK = "\033[32mOK\033[0m"
FAIL = "\033[31mFAIL\033[0m"
WARN = "\033[33mSKIP\033[0m"


def call(method: str, base: str, path: str, body=None, params=None):
    url = base + path
    if params:
        url += "?" + urllib.parse.urlencode(params)
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read()
            headers = {k.lower(): v for k, v in resp.headers.items()}
            return resp.status, headers, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            payload = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            payload = raw.decode(errors="replace")
        headers = {k.lower(): v for k, v in (exc.headers or {}).items()}
        return exc.code, headers, payload


def csv_delivery(store: str, start: int, end: int) -> list[dict]:
    rows = []
    with open(SAMPLE, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if (
                r["biz_date"] == BIZ
                and r["store_code"] == store
                and r["store_status"] == "closed"
                and start <= int(r["seq_no"]) <= end
            ):
                rows.append({"seq_no": int(r["seq_no"]), "amount_cents": int(r["amount_cents"])})
    return rows


def csv_reference(store: str) -> dict[int, int]:
    return {
        int(r["seq_no"]): int(r["amount_cents"])
        for r in csv.DictReader(open(SAMPLE, newline="", encoding="utf-8"))
        if r["biz_date"] == BIZ and r["store_code"] == store and r["store_status"] == "closed"
    }


def section(title: str) -> None:
    print(f"\n{'=' * 72}\n{title}\n{'=' * 72}")


def expect(condition: bool, message: str, failures: list[str]) -> bool:
    print(f"  [{OK if condition else FAIL}] {message}")
    if not condition:
        failures.append(message)
    return condition


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("base_url", nargs="?", default="http://127.0.0.1:8000")
    parser.add_argument("--db", default=None, help="path to settlement.db for direct SQL scenarios")
    args = parser.parse_args()
    base = args.base_url.rstrip("/")
    failures: list[str] = []

    status, _, health = call("GET", base, "/healthz")
    print("health:", status, health)
    if status != 200 or not (health or {}).get("ok"):
        print("服务不可用，请先启动：docker compose up --build 或 uvicorn app.main:app")
        return 2

    # ------------------------------------------------------------------
    # Scenario 1: fresh verified batch publishes on the cached fast path.
    # ------------------------------------------------------------------
    section("场景 1：已逐笔核对的区间发布 -> 跳过两仓明细读取，沿用原结论")
    rows_a = csv_delivery(STORE, 1, 10)
    status, _, created_a = call("POST", base, "/api/v1/migration/batches", {
        "biz_date": BIZ, "store_code": STORE, "seq_start": 1, "seq_end": 10, "rows": rows_a,
    })
    print("  create A(1..10):", status, "state=", created_a.get("state"),
          "old=", created_a.get("old_rows"), "笔/", created_a.get("old_sum_cents"), "分",
          "lake=", created_a.get("lake_rows"), "笔/", created_a.get("lake_sum_cents"), "分")
    if not expect(status == 201 and created_a["state"] == "verified",
                  "A 交付并核对通过", failures):
        return _summary(failures)

    status, headers, pub_a = call(
        "POST", base, f"/api/v1/migration/batches/{created_a['id']}/publish")
    mode = headers.get("x-migration-publish-check")
    reason = headers.get("x-migration-publish-reason")
    print("  publish A:", status, json.dumps(pub_a, ensure_ascii=False))
    print(f"  response header X-Migration-Publish-Check={mode!r} reason={reason!r}")
    expect(status == 200 and pub_a["state"] == "published", "A 发布成功", failures)
    expect(mode == "cached", "A 走 cached 快路径（未读两仓明细）", failures)
    expect(pub_a["rows"] == created_a["lake_rows"]
           and pub_a["sum_cents"] == created_a["lake_sum_cents"],
           "回执笔数/金额采用本次沿用的核对结论", failures)

    # ------------------------------------------------------------------
    # Scenario 2: neighbour publish + cleanup must not invalidate B.
    # ------------------------------------------------------------------
    section("场景 2：同店同日别段发布/清理后，未变区间 B(11..20) 照样跳过")
    rows_b = csv_delivery(STORE, 11, 20)
    status, _, created_b = call("POST", base, "/api/v1/migration/batches", {
        "biz_date": BIZ, "store_code": STORE, "seq_start": 11, "seq_end": 20, "rows": rows_b,
    })
    expect(status == 201 and created_b["state"] == "verified", "B(11..20) 核对通过", failures)

    rows_c = csv_delivery(STORE, 21, 30)
    status, _, created_c = call("POST", base, "/api/v1/migration/batches", {
        "biz_date": BIZ, "store_code": STORE, "seq_start": 21, "seq_end": 30, "rows": rows_c,
    })
    expect(status == 201 and created_c["state"] == "verified", "C(21..30) 核对通过", failures)

    status, headers, pub_c = call(
        "POST", base, f"/api/v1/migration/batches/{created_c['id']}/publish")
    print("  publish C:", status, pub_c.get("state"),
          "mode=", headers.get("x-migration-publish-check"))
    expect(status == 200 and headers.get("x-migration-publish-check") == "cached",
           "C 自身也是 cached", failures)

    status, _, cleaned = call("POST", base, "/api/v1/migration/cleanup", {"biz_date": BIZ})
    print("  cleanup day:", status, "deleted=", cleaned.get("total_rows_deleted"),
          "ranges=", [c["batch_id"] for c in cleaned.get("cleaned", [])])
    expect(status == 200, "清理已发布区间旧副本成功（A、C 的 1..10/21..30）", failures)

    # Batch publish endpoint: still one independent transaction per ref.
    status, headers, pub_batch = call("POST", base, "/api/v1/migration/publish", {
        "biz_date": BIZ,
        "batches": [{"store_code": STORE, "start_seq": 11, "end_seq": 20}],
    })
    modes = headers.get("x-migration-publish-checks")
    print("  batch publish B:", status, json.dumps(pub_batch, ensure_ascii=False))
    print("  batch header X-Migration-Publish-Checks=", modes,
          "cached=", headers.get("x-migration-publish-cached"),
          "rechecked=", headers.get("x-migration-publish-rechecked"))
    expect(status == 200 and pub_batch[0]["state"] == "published",
           "B 经批量发布接口逐区间提交成功", failures)
    expect(modes == "cached", "B 不受 A/C 发布与清理影响，仍走 cached", failures)

    # ------------------------------------------------------------------
    # Scenario 3: direct SQLite correction racing publish.
    # ------------------------------------------------------------------
    section("场景 3：运维直接写 SQLite 的并发更正 -> 识别/首处差异/旧仓供数/修复重核")
    rows_d = csv_delivery(STORE, 31, 40)
    status, _, created_d = call("POST", base, "/api/v1/migration/batches", {
        "biz_date": BIZ, "store_code": STORE, "seq_start": 31, "seq_end": 40, "rows": rows_d,
    })
    expect(status == 201 and created_d["state"] == "verified", "D(31..40) 核对通过", failures)
    d_id = created_d["id"]
    target_seq = 33
    ref_amount = csv_reference(STORE)[target_seq]

    if not args.db:
        print(f"  [{WARN}] 未提供 --db，跳过直接 SQLite 并发更正演练；")
        print("         本地演练: python tools/demo_publish_skip.py", base,
              f"--db <settlement.db 路径>")
    else:
        print(f"  使用数据库文件: {args.db}")
        corrector = sqlite3.connect(args.db, timeout=15, isolation_level=None)
        http_result: dict = {}

        def publish_d() -> None:
            http_result["status"], http_result["headers"], http_result["body"] = call(
                "POST", base, f"/api/v1/migration/batches/{d_id}/publish")

        try:
            # Hold the writer lock, correct seq 33 directly in SQLite (+1 cent),
            # then race the publish request while the lock is still held.
            corrector.execute("BEGIN IMMEDIATE")
            corrector.execute(
                "UPDATE ledger_old SET amount_cents = amount_cents + 1 "
                "WHERE biz_date = ? AND store_code = ? AND seq_no = ?",
                (BIZ, STORE, target_seq),
            )
            print(f"  已在事务中直接更正 ledger_old {STORE}/{target_seq} +1 分并持有写锁")
            worker = threading.Thread(target=publish_d, daemon=True)
            worker.start()
            threading.Event().wait(1.0)  # let the publish reach the lock/gate
            corrector.execute("COMMIT")
            worker.join(timeout=20)

            st = http_result.get("status")
            body = http_result.get("body") or {}
            print("  并发发布结果:", st, json.dumps(body, ensure_ascii=False))
            expect(st == 409 and body.get("error", {}).get("code") == "verify_failed",
                   "并发更正被识别，发布被拒(409 verify_failed)", failures)
            mm = (body.get("error") or {}).get("detail", {}).get("mismatch")
            expect(bool(mm and mm.get("seq_no") == target_seq),
                   f"记录首处差异 seq_no={target_seq}: {mm}", failures)

            status, _, batches = call(
                "GET", base, "/api/v1/migration/batches", params={"biz_date": BIZ, "store_code": STORE})
            d_state = next(b["state"] for b in batches["items"] if b["id"] == d_id)
            expect(d_state == "mismatch", f"D 状态落为 mismatch（实际 {d_state}）", failures)

            status, _, page = call("GET", base, "/api/v1/settlements", params={
                "biz_date": BIZ, "store_code": STORE, "page_size": 100})
            served_33 = next(i for i in page["items"] if i["seq_no"] == target_seq)
            print("  更正后供数行:", json.dumps(served_33, ensure_ascii=False))
            expect(served_33["source"] == "old" and served_33["amount_cents"] == ref_amount + 1,
                   "不符期间该段继续由旧仓供数（含更正后的金额）", failures)

            # Repair the operator correction and re-verify through the API.
            corrector.execute(
                "UPDATE ledger_old SET amount_cents = amount_cents - 1 "
                "WHERE biz_date = ? AND store_code = ? AND seq_no = ?",
                (BIZ, STORE, target_seq),
            )
            print(f"  运维已把 {target_seq} 金额改回 {ref_amount} 分")
        finally:
            corrector.close()

        status, _, reverified = call(
            "POST", base, f"/api/v1/migration/batches/{d_id}/verify")
        print("  重新核对 D:", status, reverified.get("state"),
              "mismatch=", reverified.get("first_mismatch"))
        expect(status == 200 and reverified["state"] == "verified",
               "修复后按原口径重核通过", failures)

        status, headers, pub_d = call(
            "POST", base, f"/api/v1/migration/batches/{d_id}/publish")
        mode_d = headers.get("x-migration-publish-check")
        print("  修复后发布 D:", status, pub_d.get("state"), "mode=", mode_d)
        expect(status == 200 and pub_d["state"] == "published" and mode_d == "cached",
               "重核结论有效后发布走 cached", failures)

        status, _, page = call("GET", base, "/api/v1/settlements", params={
            "biz_date": BIZ, "store_code": STORE, "page_size": 100})
        served_33 = next(i for i in page["items"] if i["seq_no"] == target_seq)
        expect(served_33["source"] == "lake" and served_33["amount_cents"] == ref_amount,
               "切换后 seq33 由湖仓供数且金额与原结论一致", failures)

    # ------------------------------------------------------------------
    # Scenario 4: legacy batch without the judgment basis -> full re-check.
    # ------------------------------------------------------------------
    section("场景 4：旧批次缺少判断依据（basis_log_seq 为空）-> 按原口径重核后发布")
    if not args.db:
        print(f"  [{WARN}] 未提供 --db，跳过旧批次演练；该路径已由 pytest "
              "test_verified_batch_with_null_basis_runs_original_recheck 与 "
              "test_legacy_volume_schema_migrates_and_old_batch_publishes 覆盖")
    else:
        legacy = sqlite3.connect(args.db, timeout=15, isolation_level=None)
        try:
            ref_sum = sum(csv_reference(STORE2)[s] for s in range(1, 11)
                          if s in csv_reference(STORE2))
            legacy.execute("BEGIN IMMEDIATE")
            cur = legacy.execute(
                """
                INSERT INTO batches (
                    biz_date, store_code, start_seq, end_seq, state,
                    old_rows, old_sum_cents, lake_rows, lake_sum_cents, created_at
                ) VALUES (?, ?, 1, 10, 'verified', 10, ?, 10, ?, '2026-12-01T00:00:00Z')
                """,
                (BIZ, STORE2, ref_sum, ref_sum),
            )
            legacy_id = int(cur.lastrowid)
            legacy.execute(
                """
                INSERT INTO ledger_lake (biz_date, store_code, seq_no, amount_cents, batch_id)
                SELECT biz_date, store_code, seq_no, amount_cents, ?
                FROM ledger_old
                WHERE biz_date = ? AND store_code = ? AND seq_no BETWEEN 1 AND 10
                """,
                (legacy_id, BIZ, STORE2),
            )
            legacy.execute("COMMIT")
            print(f"  已直接写入旧批次 id={legacy_id}（S002 1..10，basis 为空）及湖仓副本")
        finally:
            legacy.close()

        status, headers, pub_e = call(
            "POST", base, f"/api/v1/migration/batches/{legacy_id}/publish")
        mode_e = headers.get("x-migration-publish-check")
        reason_e = headers.get("x-migration-publish-reason")
        print("  旧批次发布:", status, json.dumps(pub_e, ensure_ascii=False))
        print(f"  header mode={mode_e!r} reason={reason_e!r}")
        expect(status == 200 and pub_e["state"] == "published", "旧批次经原口径重核后发布", failures)
        expect(mode_e == "rechecked" and reason_e == "basis_missing",
               "缺少判断依据 -> rechecked/basis_missing（读两仓明细重核）", failures)
        expect(pub_e["rows"] == 10 and pub_e["sum_cents"] == ref_sum,
               f"回执笔数/金额以本次重核结论为准（10 笔 / {ref_sum} 分）", failures)

    # ------------------------------------------------------------------
    # Final integrity walk for S001 against the CSV reference.
    # ------------------------------------------------------------------
    section("收尾：S001 全区间续读与 CSV 参考逐笔比对")
    cursor = None
    served: list[tuple[int, int, str]] = []
    while True:
        params = {"biz_date": BIZ, "store_code": STORE, "page_size": 20}
        if cursor:
            params["cursor"] = cursor
        status, _, body = call("GET", base, "/api/v1/settlements", params=params)
        if status != 200:
            expect(False, f"分页读取失败: {status} {body}", failures)
            break
        served.extend((i["seq_no"], i["amount_cents"], i["source"]) for i in body["items"])
        if not body["page"]["has_more"]:
            break
        cursor = body["page"]["next_cursor"]

    ref = csv_reference(STORE)
    got_map = {seq: amt for seq, amt, _ in served}
    expect(len(served) == len(set(s for s, _, _ in served)), "无重复流水", failures)
    expect(got_map == ref, f"全部 {len(ref)} 笔金额与旧仓 CSV 参考一致", failures)
    sources = sorted({src for _, _, src in served})
    print("  S001 服务行数:", len(served), "参考行数:", len(ref), "来源:", sources)

    return _summary(failures)


def _summary(failures: list[str]) -> int:
    print(f"\n{'=' * 72}")
    if failures:
        print(f"演示未通过 {len(failures)} 项:")
        for msg in failures:
            print(f"  - {msg}")
        return 1
    print("全部演练通过：跳过明细读取 / 并发更正识别 / 旧批次重核发布 均符合预期")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
