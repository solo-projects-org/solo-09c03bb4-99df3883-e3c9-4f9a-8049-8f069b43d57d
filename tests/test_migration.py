"""Migration, mid-cursor switching, cleanup and mismatch behaviour."""
from __future__ import annotations

from .conftest import flatten, walk

BIZ = "2026-11-30"
STORE = "S001"


def create(client, start, end, rows=None, store=STORE, biz=BIZ):
    payload = {"biz_date": biz, "store_code": store, "seq_start": start, "seq_end": end}
    if rows is not None:
        payload["rows"] = rows
    return client.post("/api/v1/migration/batches", json=payload)


def publish(client, start, end, store=STORE, biz=BIZ):
    return client.post(
        "/api/v1/migration/publish",
        json={
            "biz_date": biz,
            "batches": [{"store_code": store, "start_seq": start, "end_seq": end}],
        },
    )


def cleanup(client, batch_id=None):
    body = {"biz_date": BIZ}
    if batch_id is not None:
        body["batch_id"] = batch_id
    return client.post("/api/v1/migration/cleanup", json=body)


def test_verify_publish_switches_source(client, expected_closed):
    created = create(client, 1, 20)
    assert created.status_code == 201, created.text
    assert created.json()["state"] == "verified"
    assert created.json()["old_sum_cents"] == created.json()["lake_sum_cents"]

    published = publish(client, 1, 20)
    assert published.status_code == 200, published.text
    assert published.json()[0]["state"] == "published"

    after = _rows_with_source(client)
    assert flatten([{"items": [{"seq_no": s, "store_code": st, "amount_cents": a}
                               for s, st, a, _ in after]}]) == expected_closed[BIZ]
    for seq, store, _, src in after:
        if store == STORE and 1 <= seq <= 20:
            assert src == "lake", (store, seq)
        elif store == STORE:
            assert src == "old", (store, seq)
        else:
            assert src == "old", (store, seq)  # other stores untouched


def test_mismatch_keeps_old_source(client):
    # S001 serial 5 amount, deliberately wrong by one cent.
    resp = client.get("/api/v1/migration/batches", params={"biz_date": BIZ})
    assert resp.status_code == 200
    rows = client.get(
        "/api/v1/settlements", params={"biz_date": BIZ, "store_code": STORE, "page_size": 100}
    ).json()["items"]
    bad = [{"seq_no": r["seq_no"], "amount_cents": r["amount_cents"]} for r in rows
           if 1 <= r["seq_no"] <= 10]
    bad[4]["amount_cents"] += 1

    created = create(client, 1, 10, rows=bad)
    assert created.status_code == 201, created.text
    body = created.json()
    assert body["state"] == "mismatch"
    assert body["first_mismatch"]["seq_no"] == bad[4]["seq_no"]

    # Publishing a mismatched batch must fail and leave the range on old.
    pub = publish(client, 1, 10)
    assert pub.status_code == 409
    assert pub.json()["error"]["code"] == "batch_not_verified"

    served = _rows_with_source(client)
    for seq, _, _, src in served:
        assert src == "old"
    assert flatten([{"items": [{"seq_no": s, "store_code": st, "amount_cents": a}
                               for s, st, a, _ in served]}]) == _all(client)


def test_cursor_walk_across_both_warehouses(client, expected_closed):
    """Page 1 is read, then a later range is published and cleaned; the walk
    continues from the original cursor without duplicates or missing rows."""
    pages, cursor = walk(client, BIZ, 6, store_code=STORE, stop_after_pages=1)
    first = flatten(pages)
    assert all(src in ("old",) for src in [i["source"] for i in pages[0]["items"]])

    assert create(client, 1, 20).json()["state"] == "verified"
    assert publish(client, 1, 20).status_code == 200
    assert cleanup(client).status_code == 200

    rest = _walk_from(client, cursor, page_size=6, store_code=STORE)
    combined = first + rest
    assert combined == [
        r for r in expected_closed[BIZ] if r[1] == STORE
    ], combined
    seqs = [seq for seq, _, _ in combined]
    assert len(seqs) == len(set(seqs))

    # Sources must be mixed across the page boundary.
    seen = {i["source"] for p in _pages_from(client, cursor, 6, STORE) for i in p["items"]}
    assert "lake" in seen


def test_page_straddles_old_and_lake(client):
    # S001 serials 1..40; publish 1..20 only.
    assert create(client, 1, 20).status_code == 201
    assert publish(client, 1, 20).status_code == 200
    body = client.get(
        "/api/v1/settlements",
        params={"biz_date": BIZ, "store_code": STORE, "page_size": 25},
    ).json()
    sources = [i["source"] for i in body["items"]]
    assert sources[0] == "lake"
    assert sources[-1] == "old"
    assert set(body["page"]["sources"]) == {"lake", "old"}
    assert set(sources) == {"lake", "old"}
    # the boundary is exactly after serial 20
    boundary = [(i["seq_no"], i["source"]) for i in body["items"] if i["seq_no"] in (20, 21)]
    assert boundary == [(20, "lake"), (21, "old")]


def test_cleanup_does_not_change_amounts_or_skip(client, expected_closed):
    assert create(client, 1, 20).status_code == 201
    assert publish(client, 1, 20).status_code == 200
    pages_before, _ = walk(client, BIZ, 7)
    assert cleanup(client).status_code == 200
    pages_after, _ = walk(client, BIZ, 7)
    assert flatten(pages_before) == flatten(pages_after) == expected_closed[BIZ]

    # Old rows behind the batch are gone, lake rows remain.
    conn_rows = client.get(
        "/api/v1/migration/batches", params={"biz_date": BIZ, "store_code": STORE}
    ).json()["items"]
    assert conn_rows[0]["state"] == "cleaned"


def test_cleanup_requires_published(client):
    created = create(client, 1, 20).json()
    resp = cleanup(client, batch_id=created["id"])
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "batch_not_published"


def test_overlapping_ranges_rejected(client):
    assert create(client, 1, 20).status_code == 201
    overlap = create(client, 15, 30)
    assert overlap.status_code == 409
    assert overlap.json()["error"]["code"] == "range_overlap"
    assert create(client, 21, 30).status_code == 201
    assert publish(client, 21, 30).status_code == 200
    # An active range stays protected.
    assert create(client, 1, 20).status_code == 409


def test_redelivery_replaces_mismatched_batch(client):
    rows = client.get(
        "/api/v1/settlements", params={"biz_date": BIZ, "store_code": STORE, "page_size": 100}
    ).json()["items"]
    bad = [
        {"seq_no": r["seq_no"], "amount_cents": r["amount_cents"] + (1 if r["seq_no"] == 2 else 0)}
        for r in rows
        if 1 <= r["seq_no"] <= 10
    ]
    first = create(client, 1, 10, rows=bad).json()
    assert first["state"] == "mismatch"

    # A new delivery for the same interval must not trip over the stale batch.
    full = [{"seq_no": r["seq_no"], "amount_cents": r["amount_cents"]}
            for r in rows if 1 <= r["seq_no"] <= 10]
    fixed = create(client, 1, 10, rows=full)
    assert fixed.status_code == 201, fixed.text
    assert fixed.json()["state"] == "verified"
    # The replaced batch's lake rows are gone; no orphaned copies remain.
    for seq in [r["seq_no"] for r in rows if 1 <= r["seq_no"] <= 10]:
        assert _lake_count(client, seq) == 1
    # Absent serials stay absent even if the first delivery carried a phantom.
    assert _lake_count(client, 7) == 0
    assert publish(client, 1, 10).status_code == 200


def test_redelivery_with_shifted_range_replaces_mismatch(client):
    """A mismatch staged over 1..10 must not block a re-delivery over 5..15."""
    rows = client.get(
        "/api/v1/settlements", params={"biz_date": BIZ, "store_code": STORE, "page_size": 100}
    ).json()["items"]
    amounts = {r["seq_no"]: r["amount_cents"] for r in rows}
    bad = [{"seq_no": s, "amount_cents": amounts[s] + 1} for s in (1, 2, 3, 4, 5, 6, 9, 10)]
    assert create(client, 1, 10, rows=bad).json()["state"] == "mismatch"

    good = [{"seq_no": s, "amount_cents": amounts[s]} for s in amounts if 5 <= s <= 15]
    resp = create(client, 5, 15, rows=good)
    assert resp.status_code == 201, resp.text
    assert resp.json()["state"] == "verified"
    assert publish(client, 5, 15).status_code == 200
    # Serials 1..4 were never published and are still served by the old side.
    served = {i["seq_no"]: i["source"] for i in client.get(
        "/api/v1/settlements",
        params={"biz_date": BIZ, "store_code": STORE, "page_size": 100},
    ).json()["items"]}
    assert served[4] == "old"
    assert served[5] == "lake"


def _lake_count(client, seq):
    from app.db import connect
    import os

    conn = connect(os.environ["SETTLEMENT_DB"])
    try:
        return conn.execute(
            "SELECT COUNT(*) AS n FROM ledger_lake WHERE biz_date=? AND store_code=? AND seq_no=?",
            (BIZ, STORE, seq),
        ).fetchone()["n"]
    finally:
        conn.close()


def test_publish_recheck_catches_old_warehouse_drift(client, conn):
    created = create(client, 1, 10).json()
    assert created["state"] == "verified"
    conn.execute(
        "UPDATE ledger_old SET amount_cents = amount_cents + 1 WHERE biz_date = ? AND store_code = ? AND seq_no = 3",
        (BIZ, STORE),
    )
    resp = publish(client, 1, 10)
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "verify_failed"
    state = client.get(
        "/api/v1/migration/batches", params={"biz_date": BIZ, "store_code": STORE}
    ).json()["items"][0]["state"]
    assert state == "mismatch"
    served = _rows_with_source(client)
    assert all(src == "old" for _, _, _, src in served)


def test_open_store_day_cannot_migrate(client):
    resp = create(client, 1, 2, store="S004")
    assert resp.status_code == 409
    assert resp.json()["error"]["code"] == "store_day_open"


# helpers -----------------------------------------------------------------


def _rows_with_source(client):
    pages, _ = walk(client, BIZ, 200)
    return [(i["seq_no"], i["store_code"], i["amount_cents"], i["source"])
            for p in pages for i in p["items"]]


def _all(client):
    pages, _ = walk(client, BIZ, 200)
    return flatten(pages)


def _pages_from(client, cursor, page_size, store_code):
    out = []
    while cursor:
        body = client.get(
            "/api/v1/settlements",
            params={"biz_date": BIZ, "cursor": cursor, "page_size": page_size,
                    "store_code": store_code},
        ).json()
        out.append(body)
        cursor = body["page"]["next_cursor"] if body["page"]["has_more"] else None
    return out


def _walk_from(client, cursor, page_size, store_code):
    return [entry for page in _pages_from(client, cursor, page_size, store_code)
            for entry in [(i["seq_no"], i["store_code"], i["amount_cents"]) for i in page["items"]]]
