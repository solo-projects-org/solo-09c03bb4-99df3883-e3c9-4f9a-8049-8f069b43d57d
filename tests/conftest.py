"""Shared fixtures: an isolated SQLite database seeded from the sample CSV."""
from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "data" / "old_warehouse.csv"

_TMP = tempfile.mkdtemp(prefix="settlement-tests-")
os.environ["SETTLEMENT_DB"] = str(Path(_TMP) / "settlement.db")

sys.path.insert(0, str(ROOT))

from app.db import connect, init_db  # noqa: E402
from app.seed import load_csv  # noqa: E402


@pytest.fixture()
def db_path(tmp_path, monkeypatch):
    path = tmp_path / "settlement.db"
    monkeypatch.setenv("SETTLEMENT_DB", str(path))
    init_db(str(path))
    conn = connect(str(path))
    try:
        load_csv(conn, str(SAMPLE))
    finally:
        conn.close()
    return str(path)


@pytest.fixture()
def conn(db_path):
    c = connect(db_path)
    try:
        yield c
    finally:
        c.close()


@pytest.fixture()
def client(db_path, monkeypatch):
    from fastapi.testclient import TestClient

    import app.main as main

    monkeypatch.setattr(main, "DB_PATH", db_path)
    with TestClient(main.app) as c:
        yield c


@pytest.fixture()
def expected_closed():
    """Reference rows from the old warehouse for closed store-days only."""
    import csv
    from collections import defaultdict

    rows = defaultdict(list)
    with open(SAMPLE, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if r["store_status"] != "closed":
                continue
            rows[r["biz_date"]].append(
                (int(r["seq_no"]), r["store_code"], int(r["amount_cents"]))
            )
    return {d: sorted(v) for d, v in rows.items()}


def walk(client, biz_date, page_size, store_code=None, stop_after_pages=None, on_page=None):
    pages = []
    cursor = None
    while True:
        params = {"biz_date": biz_date, "page_size": page_size}
        if cursor:
            params["cursor"] = cursor
        if store_code:
            params["store_code"] = store_code
        resp = client.get("/api/v1/settlements", params=params)
        assert resp.status_code == 200, resp.text
        body = resp.json()
        pages.append(body)
        if on_page:
            on_page(len(pages), body)
        if stop_after_pages and len(pages) >= stop_after_pages:
            return pages, body["page"]["next_cursor"]
        if not body["page"]["has_more"]:
            return pages, None
        cursor = body["page"]["next_cursor"]
        assert cursor


def flatten(pages):
    return [
        (item["seq_no"], item["store_code"], item["amount_cents"])
        for page in pages
        for item in page["items"]
    ]
