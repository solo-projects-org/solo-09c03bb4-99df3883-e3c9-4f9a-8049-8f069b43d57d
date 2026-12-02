"""Pagination correctness on a single source."""
from __future__ import annotations

from .conftest import flatten, walk


def test_first_page_and_cursor_shape(client):
    resp = client.get(
        "/api/v1/settlements", params={"biz_date": "2026-11-30", "page_size": 7}
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["page"]["count"] == 7
    assert body["page"]["has_more"] is True
    assert body["page"]["sources"] == ["old"]
    items = body["items"]
    assert all(item["source"] == "old" for item in items)
    assert all(item["amount_cents"] > 0 for item in items)
    keys = [(i["seq_no"], i["store_code"]) for i in items]
    assert keys == sorted(keys)
    assert body["page"]["next_cursor"]


def test_full_walk_matches_old_warehouse(client, expected_closed):
    for page_size in (1, 3, 7, 20, 100):
        pages, cursor = walk(client, "2026-11-30", page_size)
        assert cursor is None
        assert flatten(pages) == expected_closed["2026-11-30"], f"page_size={page_size}"
        numbers = [(seq, store) for seq, store, _ in flatten(pages)]
        assert len(numbers) == len(set(numbers))


def test_open_store_day_is_excluded(client):
    pages, _ = walk(client, "2026-11-30", 50)
    stores = {store for _, store, _ in flatten(pages)}
    assert "S004" not in stores  # S004 is open on 2026-11-30


def test_store_filter(client, expected_closed):
    pages, _ = walk(client, "2026-11-30", 4, store_code="S002")
    rows = flatten(pages)
    assert rows == [r for r in expected_closed["2026-11-30"] if r[1] == "S002"]


def test_sparse_serials_preserved(client):
    pages, _ = walk(client, "2026-11-30", 5, store_code="S001")
    numbers = {seq for seq, _, _ in flatten(pages)}
    assert 7 not in numbers and 8 not in numbers and 23 not in numbers
    assert {1, 6, 9} <= numbers


def test_no_data_day(client):
    resp = client.get("/api/v1/settlements", params={"biz_date": "2026-12-31"})
    assert resp.status_code == 200
    assert resp.json() == {
        "items": [],
        "page": {"count": 0, "has_more": False, "next_cursor": None, "sources": []},
    }


def test_bad_cursor_and_mismatch(client):
    assert (
        client.get(
            "/api/v1/settlements",
            params={"biz_date": "2026-11-30", "cursor": "not-a-cursor"},
        ).status_code
        == 400
    )
    pages, _ = walk(client, "2026-11-30", 5, stop_after_pages=1)
    cursor = pages[0]["page"]["next_cursor"]
    resp = client.get(
        "/api/v1/settlements", params={"biz_date": "2026-12-01", "cursor": cursor}
    )
    assert resp.status_code == 400
    assert resp.json()["error"]["code"] == "cursor_mismatch"


def test_page_size_validation(client):
    resp = client.get(
        "/api/v1/settlements", params={"biz_date": "2026-11-30", "page_size": 0}
    )
    assert resp.status_code == 422
    resp = client.get(
        "/api/v1/settlements", params={"biz_date": "2026-11-30", "page_size": 1000}
    )
    assert resp.status_code == 422
