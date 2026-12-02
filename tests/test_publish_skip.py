"""Publish API optimisation: cached conclusion reuse vs. forced re-check.

Covers the brief's three required trial scenarios in automated form:

* skipping the two-warehouse detail reads when the interval is unchanged since
  the last passing check (and the receipt adopts that conclusion);
* detecting committed changes made by a direct SQLite correction -- including
  a correction racing the publish under the write lock -- and recording the
  first mismatch while the segment keeps serving from the old warehouse;
* publishing an "old batch" that lacks the change basis (a NULL watermark,
  plus a database built with the previous release's schema/volume), which must
  fall back to the original row-by-row re-check.

Also asserts that publishing/cleaning *neighbouring* ranges does not
invalidate an unchanged interval's cached conclusion (key-scoped journal).
"""
from __future__ import annotations

import sqlite3
import threading
import time
from collections import Counter

import pytest

from app import service
from app.db import connect

from .conftest import SAMPLE
from .test_migration import BIZ, STORE, cleanup, create, publish


@pytest.fixture()
def detail_reads(monkeypatch):
    """Count calls to the two detail-table readers inside the service."""
    calls: Counter[str] = Counter({"old": 0, "lake": 0})
    old_map = service._old_map
    lake_map = service._lake_map

    def count_old(*args, **kwargs):
        calls["old"] += 1
        return old_map(*args, **kwargs)

    def count_lake(*args, **kwargs):
        calls["lake"] += 1
        return lake_map(*args, **kwargs)

    monkeypatch.setattr(service, "_old_map", count_old)
    monkeypatch.setattr(service, "_lake_map", count_lake)
    return calls


def _batch_by_id(client, batch_id):
    items = client.get(
        "/api/v1/migration/batches", params={"biz_date": BIZ, "store_code": STORE}
    ).json()["items"]
    return next(b for b in items if b["id"] == batch_id)


# ---------------------------------------------------------------------------
# Fast path: no detail reads, receipt adopts the recorded conclusion
# ---------------------------------------------------------------------------


def test_freshly_verified_batch_publish_skips_detail_reads(client, detail_reads):
    verified = create(client, 1, 20).json()
    assert verified["state"] == "verified"
    detail_reads["old"] = detail_reads["lake"] = 0

    resp = client.post(f"/api/v1/migration/batches/{verified['id']}/publish")
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["state"] == "published"

    # The optimisation's core promise: neither warehouse detail map is read.
    assert dict(detail_reads) == {"old": 0, "lake": 0}
    assert resp.headers["x-migration-publish-check"] == "cached"
    assert resp.headers["x-migration-publish-reason"] == "unchanged_since_last_check"

    # The receipt's counts/amount are exactly the adopted check conclusion.
    assert body["rows"] == verified["lake_rows"] == verified["old_rows"]
    assert body["sum_cents"] == verified["lake_sum_cents"] == verified["old_sum_cents"]


def test_neighbour_publish_and_cleanup_keep_other_interval_cached(
    client, detail_reads
):
    # B is checked first and stays untouched while A and C are published and
    # their old copies cleaned.  Every journal entry those operations write is
    # keyed outside B's 11..20 interval.
    batch_b = create(client, 11, 20).json()
    batch_a = create(client, 1, 10).json()
    batch_c = create(client, 21, 30).json()

    pub_a = client.post(f"/api/v1/migration/batches/{batch_a['id']}/publish")
    assert pub_a.status_code == 200, pub_a.text
    assert cleanup(client).status_code == 200  # deletes A's old rows (1..10)

    pub_c = client.post(f"/api/v1/migration/batches/{batch_c['id']}/publish")
    assert pub_c.status_code == 200, pub_c.text
    cleaned = cleanup(client)  # cleans C; A is already 'cleaned' (idempotent)
    assert cleaned.status_code == 200, cleaned.text
    assert cleaned.json()["total_rows_deleted"] >= 0

    detail_reads["old"] = detail_reads["lake"] = 0
    resp = publish(client, 11, 20)
    assert resp.status_code == 200, resp.text
    assert resp.json()[0]["state"] == "published"
    assert dict(detail_reads) == {"old": 0, "lake": 0}
    assert resp.headers["x-migration-publish-checks"] == "cached"
    assert resp.headers["x-migration-publish-cached"] == "1"
    assert resp.headers["x-migration-publish-rechecked"] == "0"

    # All three published ranges (1..30) now serve from the lake; S001
    # serials beyond 30 and every other store still come from the old side.
    served = client.get(
        "/api/v1/settlements",
        params={"biz_date": BIZ, "store_code": STORE, "page_size": 100},
    ).json()["items"]
    for item in served:
        if item["seq_no"] <= 30:
            assert item["source"] == "lake", item
        else:
            assert item["source"] == "old", item


# ---------------------------------------------------------------------------
# Change detection: direct SQLite corrections (UPDATE / INSERT / DELETE)
# ---------------------------------------------------------------------------


def test_direct_sqlite_update_forces_recheck_and_records_first_mismatch(
    client, conn, detail_reads
):
    verified = create(client, 1, 10).json()
    batch_id = verified["id"]
    detail_reads["old"] = detail_reads["lake"] = 0

    # Operations directly correct the old warehouse in SQLite -- no service
    # API involved; the row trigger must still journal the change.
    conn.execute(
        "UPDATE ledger_old SET amount_cents = amount_cents + 1 "
        "WHERE biz_date = ? AND store_code = ? AND seq_no = 3",
        (BIZ, STORE),
    )

    resp = client.post(f"/api/v1/migration/batches/{batch_id}/publish")
    assert resp.status_code == 409
    error = resp.json()["error"]
    assert error["code"] == "verify_failed"
    mismatch = error["detail"]["mismatch"]
    assert mismatch["seq_no"] == 3
    assert mismatch["old"] == mismatch["lake"] + 1

    # The original criteria were re-applied (both detail reads happened).
    assert dict(detail_reads) == {"old": 1, "lake": 1}

    stored = _batch_by_id(client, batch_id)
    assert stored["state"] == "mismatch"
    assert "发布前复核不一致" in (stored["reason"] or "")

    served = client.get(
        "/api/v1/settlements",
        params={"biz_date": BIZ, "store_code": STORE, "page_size": 100},
    ).json()["items"]
    assert all(
        item["source"] == "old"
        for item in served
        if item["store_code"] == STORE and 1 <= item["seq_no"] <= 10
    )


def test_direct_sqlite_insert_is_detected_with_phantom_first_diff(client, conn):
    # S001's sample deliberately omits serial 7 inside 1..10.
    verified = create(client, 1, 10).json()
    conn.execute(
        "INSERT INTO ledger_old (biz_date, store_code, seq_no, amount_cents) "
        "VALUES (?, ?, 7, 12345)",
        (BIZ, STORE),
    )
    resp = client.post(f"/api/v1/migration/batches/{verified['id']}/publish")
    assert resp.status_code == 409
    mismatch = resp.json()["error"]["detail"]["mismatch"]
    assert mismatch == {"seq_no": 7, "old": 12345, "lake": None}
    assert _batch_by_id(client, verified["id"])["state"] == "mismatch"


def test_direct_sqlite_delete_is_detected(client, conn):
    verified = create(client, 1, 10).json()
    conn.execute(
        "DELETE FROM ledger_old WHERE biz_date = ? AND store_code = ? AND seq_no = 5",
        (BIZ, STORE),
    )
    resp = client.post(f"/api/v1/migration/batches/{verified['id']}/publish")
    assert resp.status_code == 409
    mismatch = resp.json()["error"]["detail"]["mismatch"]
    assert mismatch["seq_no"] == 5
    assert mismatch["old"] is None
    assert isinstance(mismatch["lake"], int)


def test_correction_racing_publish_under_write_lock_is_detected(client, db_path):
    """A correction committed while publish waits on the write lock must be
    seen by the gate and re-checked -- the switch cannot adopt a stale basis.
    """
    verified = create(client, 1, 10).json()
    batch_id = verified["id"]

    corrector = connect(db_path)
    checks: list[service.PublishCheck] = []
    outcome: dict[str, BaseException | service.BatchOut] = {}
    try:
        # Hold the writer lock and apply the correction before the publish
        # worker starts its BEGIN IMMEDIATE.
        corrector.execute("BEGIN IMMEDIATE")
        corrector.execute(
            "UPDATE ledger_old SET amount_cents = amount_cents + 1 "
            "WHERE biz_date = ? AND store_code = ? AND seq_no = 3",
            (BIZ, STORE),
        )

        def publish_worker() -> None:
            # The connection is created inside the worker thread (sqlite3
            # connections default to check_same_thread=True).
            worker_conn = connect(db_path)
            try:
                outcome["result"] = service.publish_batch(worker_conn, batch_id, checks)
            except service.ApiError as exc:  # expected verify_failed
                outcome["error"] = exc
            finally:
                worker_conn.close()

        thread = threading.Thread(target=publish_worker, daemon=True)
        thread.start()
        # The worker blocks in BEGIN IMMEDIATE behind the corrector's lock.
        time.sleep(0.8)
        corrector.commit()
        thread.join(timeout=15)
        assert not thread.is_alive()
    finally:
        corrector.close()

    assert "error" in outcome, outcome
    exc = outcome["error"]
    assert isinstance(exc, service.ApiError)
    assert exc.status == 409 and exc.code == "verify_failed"
    assert exc.detail["mismatch"]["seq_no"] == 3
    assert checks and checks[0].mode == "rechecked"
    assert checks[0].reason.startswith("warehouse_changed:old:U:seq3")
    assert _batch_by_id(client, batch_id)["state"] == "mismatch"


def test_reverify_after_repair_rearms_cached_publish(client, conn, detail_reads):
    verified = create(client, 1, 10).json()
    batch_id = verified["id"]

    conn.execute(
        "UPDATE ledger_old SET amount_cents = amount_cents + 1 "
        "WHERE biz_date = ? AND store_code = ? AND seq_no = 3",
        (BIZ, STORE),
    )
    failed = client.post(f"/api/v1/migration/batches/{batch_id}/publish")
    assert failed.status_code == 409 and failed.json()["error"]["code"] == "verify_failed"

    # Operations repairs the correction; the clerk's re-check passes and arms
    # a fresh watermark.
    conn.execute(
        "UPDATE ledger_old SET amount_cents = amount_cents - 1 "
        "WHERE biz_date = ? AND store_code = ? AND seq_no = 3",
        (BIZ, STORE),
    )
    rechecked = client.post(f"/api/v1/migration/batches/{batch_id}/verify")
    assert rechecked.status_code == 200, rechecked.text
    assert rechecked.json()["state"] == "verified"

    detail_reads["old"] = 0
    detail_reads["lake"] = 0
    ok = client.post(f"/api/v1/migration/batches/{batch_id}/publish")
    assert ok.status_code == 200, ok.text
    assert ok.headers["x-migration-publish-check"] == "cached"
    assert dict(detail_reads) == {"old": 0, "lake": 0}


# ---------------------------------------------------------------------------
# Old batches lacking the judgment basis -> original re-check
# ---------------------------------------------------------------------------


def test_verified_batch_with_null_basis_runs_original_recheck(
    client, db_path, detail_reads
):
    verified = create(client, 1, 10).json()
    batch_id = verified["id"]

    # Simulate a batch row carried over from the previous release: the new
    # watermark column exists but the old check never recorded a basis.
    raw = connect(db_path)
    try:
        raw.execute("UPDATE batches SET basis_log_seq = NULL WHERE id = ?", (batch_id,))
    finally:
        raw.close()

    detail_reads["old"] = detail_reads["lake"] = 0
    resp = client.post(f"/api/v1/migration/batches/{batch_id}/publish")
    assert resp.status_code == 200, resp.text
    assert resp.json()["state"] == "published"
    assert resp.headers["x-migration-publish-check"] == "rechecked"
    assert resp.headers["x-migration-publish-reason"] == "basis_missing"
    assert dict(detail_reads) == {"old": 1, "lake": 1}
    # The adopted (fresh) conclusion still carries the verified figures.
    assert resp.json()["rows"] == verified["lake_rows"]
    assert resp.json()["sum_cents"] == verified["lake_sum_cents"]


def test_batch_publish_mixes_cached_and_basis_missing_per_range(
    client, db_path, detail_reads
):
    cached_batch = create(client, 1, 10).json()
    legacy_batch = create(client, 11, 20).json()

    raw = connect(db_path)
    try:
        raw.execute(
            "UPDATE batches SET basis_log_seq = NULL WHERE id = ?",
            (legacy_batch["id"],),
        )
    finally:
        raw.close()

    detail_reads["old"] = detail_reads["lake"] = 0
    resp = client.post(
        "/api/v1/migration/publish",
        json={
            "biz_date": BIZ,
            "batches": [
                {"store_code": STORE, "start_seq": 1, "end_seq": 10},
                {"store_code": STORE, "start_seq": 11, "end_seq": 20},
            ],
        },
    )
    assert resp.status_code == 200, resp.text
    assert [item["state"] for item in resp.json()] == ["published", "published"]
    assert resp.headers["x-migration-publish-checks"] == "cached,rechecked"
    assert resp.headers["x-migration-publish-cached"] == "1"
    assert resp.headers["x-migration-publish-rechecked"] == "1"
    # Only the basis-less range paid for the two detail reads.
    assert dict(detail_reads) == {"old": 1, "lake": 1}
    assert cached_batch["id"] != legacy_batch["id"]


# ---------------------------------------------------------------------------
# Upgrade of a database file created by the previous release (the persisted
# Docker volume scenario): old schema without the watermark column, journal
# table or triggers.  Startup migration must add them and the old verified
# batch must publish via the original re-check.
# ---------------------------------------------------------------------------

_LEGACY_SCHEMA = """
CREATE TABLE meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE store_days (
    biz_date   TEXT NOT NULL,
    store_code TEXT NOT NULL,
    status     TEXT NOT NULL CHECK (status IN ('closed', 'open')),
    PRIMARY KEY (biz_date, store_code)
);
CREATE TABLE ledger_old (
    biz_date     TEXT    NOT NULL,
    store_code   TEXT    NOT NULL,
    seq_no       INTEGER NOT NULL,
    amount_cents INTEGER NOT NULL,
    PRIMARY KEY (biz_date, store_code, seq_no)
);
CREATE INDEX idx_old_page ON ledger_old (biz_date, store_code, seq_no);
CREATE TABLE batches (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    biz_date      TEXT    NOT NULL,
    store_code    TEXT    NOT NULL,
    start_seq     INTEGER NOT NULL CHECK (start_seq > 0),
    end_seq       INTEGER NOT NULL CHECK (end_seq >= start_seq),
    state         TEXT    NOT NULL CHECK (
                      state IN ('pending', 'verified', 'mismatch', 'published', 'cleaned')
                  ),
    old_rows      INTEGER,
    old_sum_cents INTEGER,
    lake_rows     INTEGER,
    lake_sum_cents INTEGER,
    first_mismatch TEXT,
    reason        TEXT,
    created_at    TEXT    NOT NULL,
    published_at  TEXT,
    cleaned_at    TEXT
);
CREATE INDEX idx_batches_range ON batches (biz_date, store_code, start_seq, end_seq);
CREATE INDEX idx_batches_state ON batches (state);
CREATE TABLE ledger_lake (
    biz_date     TEXT    NOT NULL,
    store_code   TEXT    NOT NULL,
    seq_no       INTEGER NOT NULL,
    amount_cents INTEGER NOT NULL,
    batch_id     INTEGER NOT NULL REFERENCES batches(id),
    PRIMARY KEY (biz_date, store_code, seq_no)
);
CREATE INDEX idx_lake_batch ON ledger_lake (batch_id);
"""


def test_legacy_volume_schema_migrates_and_old_batch_publishes(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    import app.main as main
    from app.seed import load_csv

    legacy_path = tmp_path / "legacy-settlement.db"
    raw = sqlite3.connect(str(legacy_path))
    try:
        raw.executescript(_LEGACY_SCHEMA)
        raw.commit()
    finally:
        raw.close()

    seed_conn = connect(str(legacy_path))
    try:
        assert load_csv(seed_conn, str(SAMPLE)) is True
        seed_conn.execute("BEGIN IMMEDIATE")
        # A pre-upgrade verified batch with its lake copy, no watermark basis.
        seed_conn.execute(
            """
            INSERT INTO batches (
                id, biz_date, store_code, start_seq, end_seq, state,
                old_rows, old_sum_cents, lake_rows, lake_sum_cents, created_at
            )
            SELECT 1, '2026-11-30', 'S001', 1, 10, 'verified',
                   COUNT(*), SUM(amount_cents), COUNT(*), SUM(amount_cents),
                   '2026-12-01T00:00:00Z'
            FROM ledger_old
            WHERE biz_date = '2026-11-30' AND store_code = 'S001'
              AND seq_no BETWEEN 1 AND 10
            """
        )
        seed_conn.execute(
            """
            INSERT INTO ledger_lake
                (biz_date, store_code, seq_no, amount_cents, batch_id)
            SELECT biz_date, store_code, seq_no, amount_cents, 1
            FROM ledger_old
            WHERE biz_date = '2026-11-30' AND store_code = 'S001'
              AND seq_no BETWEEN 1 AND 10
            """
        )
        seed_conn.commit()
    finally:
        seed_conn.close()

    monkeypatch.setattr(main, "DB_PATH", str(legacy_path))
    with TestClient(main.app) as client:
        # Lifespan init_db migrated the old volume in place.
        check = connect(str(legacy_path))
        try:
            columns = {r["name"] for r in check.execute("PRAGMA table_info(batches)")}
            assert "basis_log_seq" in columns
            objects = {
                r[0]
                for r in check.execute(
                    "SELECT name FROM sqlite_master WHERE type IN ('table','trigger')"
                )
            }
            assert "warehouse_change_log" in objects
            assert "trg_ledger_old_ai" in objects
            assert "trg_ledger_lake_ad" in objects
        finally:
            check.close()

        resp = client.post("/api/v1/migration/batches/1/publish")
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["id"] == 1 and body["state"] == "published"
        assert resp.headers["x-migration-publish-check"] == "rechecked"
        assert resp.headers["x-migration-publish-reason"] == "basis_missing"
        assert body["rows"] == 8  # S001 1..10 lacks serials 7 and 8

        # The migrated triggers now journal direct corrections on the volume.
        probe = connect(str(legacy_path))
        try:
            probe.execute(
                "UPDATE ledger_old SET amount_cents = amount_cents + 1 "
                "WHERE biz_date='2026-11-30' AND store_code='S002' AND seq_no=1"
            )
            logged = probe.execute(
                "SELECT COUNT(*) AS n FROM warehouse_change_log "
                "WHERE warehouse='old' AND store_code='S002' AND seq_no=1"
            ).fetchone()["n"]
            assert logged >= 1
        finally:
            probe.close()
