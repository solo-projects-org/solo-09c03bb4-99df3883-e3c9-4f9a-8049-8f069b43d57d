"""Concurrency: migrate + clean while a cursor walk is in flight."""
from __future__ import annotations

import threading

from .conftest import flatten, walk

BIZ = "2026-11-30"


def test_walk_continues_while_batches_publish_and_clean(client):
    """The walk is driven in a background thread while the main thread flips
    intervals to the lakehouse and deletes old copies.  Every row must still be
    served exactly once with its original amount."""
    errors: list[BaseException] = []
    pages: list[dict] = []
    midpoint_cursor: list[str | None] = []

    def walker():
        try:
            cursor = None
            n = 0
            while True:
                params = {"biz_date": BIZ, "page_size": 5}
                if cursor:
                    params["cursor"] = cursor
                body = client.get("/api/v1/settlements", params=params).json()
                pages.append(body)
                n += 1
                if n == 2:
                    midpoint_cursor.append(body["page"]["next_cursor"])
                    migrated.set()
                    switched.wait(timeout=10)
                if not body["page"]["has_more"]:
                    break
                cursor = body["page"]["next_cursor"]
        except BaseException as exc:  # pragma: no cover - surfaced below
            errors.append(exc)

    migrated = threading.Event()
    switched = threading.Event()
    worker = threading.Thread(target=walker, daemon=True)
    worker.start()
    assert migrated.wait(timeout=10)

    # While the cursor sits at page 2, move the whole day to the lake in five
    # disjoint intervals and immediately clean each one.
    for start, end in [(1, 10), (11, 20), (21, 28), (29, 35), (36, 40)]:
        created = client.post(
            "/api/v1/migration/batches",
            json={"biz_date": BIZ, "store_code": "S001", "seq_start": start, "seq_end": end},
        )
        assert created.status_code == 201, created.text
        assert created.json()["state"] == "verified", created.text
        assert (
            client.post(f"/api/v1/migration/batches/{created.json()['id']}/publish").status_code
            == 200
        )
    cleaned = client.post("/api/v1/migration/cleanup", json={"biz_date": BIZ})
    assert cleaned.status_code == 200, cleaned.text
    assert cleaned.json()["total_rows_deleted"] > 0
    switched.set()
    worker.join(timeout=20)
    assert not worker.is_alive()
    assert not errors, errors

    served = flatten(pages)
    assert len(served) == len({(s, st) for s, st, _ in served})
    reference = _reference_from_old_files()
    assert served == reference
    assert "lake" in {i["source"] for p in pages for i in p["items"]}


def _reference_from_old_files():
    import csv
    from pathlib import Path

    path = Path(__file__).resolve().parents[1] / "data" / "old_warehouse.csv"
    rows = []
    with open(path, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if r["biz_date"] == BIZ and r["store_status"] == "closed":
                rows.append((int(r["seq_no"]), r["store_code"], int(r["amount_cents"])))
    return sorted(rows)


def test_cleanup_is_idempotent(client):
    created = client.post(
        "/api/v1/migration/batches",
        json={"biz_date": BIZ, "store_code": "S001", "seq_start": 1, "seq_end": 10},
    ).json()
    client.post(f"/api/v1/migration/batches/{created['id']}/publish")
    first = client.post("/api/v1/migration/cleanup", json={"biz_date": BIZ})
    second = client.post(
        "/api/v1/migration/cleanup", json={"biz_date": BIZ, "batch_id": created["id"]}
    )
    assert first.status_code == second.status_code == 200
    assert first.json()["total_rows_deleted"] > 0
    assert second.json()["total_rows_deleted"] == 0
    pages, _ = walk(client, BIZ, 7, store_code="S001")
    assert [s for s, _, _ in flatten(pages)] == [s for s, _ in _s001_serials()]


def _s001_serials():
    import csv
    from pathlib import Path

    path = Path(__file__).resolve().parents[1] / "data" / "old_warehouse.csv"
    out = []
    with open(path, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if r["biz_date"] == BIZ and r["store_code"] == "S001" and r["store_status"] == "closed":
                out.append((int(r["seq_no"]), int(r["amount_cents"])))
    return sorted(out)
