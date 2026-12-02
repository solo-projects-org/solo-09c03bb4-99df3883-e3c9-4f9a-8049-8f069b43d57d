"""Seed the database from an old-warehouse CSV sample.

CSV columns: biz_date,store_code,store_status,seq_no,amount_cents
* ``store_status`` is the store-day state (closed/open) and is repeated on each
  row for readability.
* ``amount_cents`` is an integer number of cents.

Usage:
    python -m app.seed /sample/old_warehouse.csv

The loader is a no-op when the target database already has store days, so it is
safe to run on every container start.
"""
from __future__ import annotations

import csv
import os
import sqlite3
import sys

from .db import connect, init_db


def load_csv(conn: sqlite3.Connection, csv_path: str) -> bool:
    existing = conn.execute("SELECT COUNT(*) AS n FROM store_days").fetchone()["n"]
    if existing:
        return False

    days: dict[tuple[str, str], str] = {}
    rows: list[tuple[str, str, int, int]] = []
    with open(csv_path, newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        required = {"biz_date", "store_code", "store_status", "seq_no", "amount_cents"}
        missing = required - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"CSV 缺少列: {sorted(missing)}")
        for line_no, record in enumerate(reader, start=2):
            biz_date = record["biz_date"].strip()
            store_code = record["store_code"].strip()
            status = record["store_status"].strip()
            if status not in ("closed", "open"):
                raise ValueError(f"第 {line_no} 行 store_status 非法: {status}")
            key = (biz_date, store_code)
            if key in days and days[key] != status:
                raise ValueError(f"第 {line_no} 行门店日状态冲突: {key}")
            days[key] = status
            rows.append((biz_date, store_code, int(record["seq_no"]), int(record["amount_cents"])))

    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.executemany(
            "INSERT INTO store_days (biz_date, store_code, status) VALUES (?, ?, ?)",
            [(d, s, st) for (d, s), st in sorted(days.items())],
        )
        conn.executemany(
            """
            INSERT INTO ledger_old (biz_date, store_code, seq_no, amount_cents)
            VALUES (?, ?, ?, ?)
            """,
            rows,
        )
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")
    return True


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("usage: python -m app.seed <old_warehouse.csv>", file=sys.stderr)
        return 2
    db_path = os.environ.get("SETTLEMENT_DB", "/data/settlement.db")
    os.makedirs(os.path.dirname(db_path) or ".", exist_ok=True)
    init_db(db_path)
    conn = connect(db_path)
    try:
        loaded = load_csv(conn, argv[1])
    finally:
        conn.close()
    print("seeded" if loaded else "already seeded, skipped")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
