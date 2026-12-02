"""Settlement paging and lakehouse migration rules.

Serving rule (the core invariant)
---------------------------------
A page is the ordered union of:

* rows from ``ledger_old`` that belong to a **closed** store-day and are
  **not shadowed** by an active lake batch;
* rows from ``ledger_lake`` whose batch is active (``published``/``cleaned``).

A range only becomes active after its lake copy has been row-by-row verified
against the old warehouse.  Both copies carry the same
(biz_date, store_code, seq_no) key and the same integer-cent amount, so
switching the source in the middle of a cursor walk can neither duplicate nor
skip a row, nor change an amount.  Cleanup only removes old rows behind an
active batch, so it never changes what is served and does not need to wait for
any cursor to finish.

Ordering is ``(seq_no, store_code)`` -- serial number ascending, store code as
the deterministic tie-break.  Paging is key-set based, never OFFSET based.
"""
from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any

from .db import read_tx, write_tx
from .models import (
    ACTIVE_STATES,
    BatchOut,
    BatchRequest,
    CleanupRequest,
    CleanupResponse,
    CursorPosition,
    EntryOut,
    PageMeta,
    PageResponse,
    PublishRequest,
    VerifyResponse,
    cursor_fingerprint,
    encode_cursor,
)

MAX_RANGE = 1_000_000
MAX_PAGE_SIZE = 200
DEFAULT_PAGE_SIZE = 20


@dataclass(frozen=True)
class PublishCheck:
    """How one publish settled its verification at the switch instant.

    ``mode="cached"`` means the stored conclusion of the last successful
    check was adopted after the change journal proved the interval untouched;
    neither detail table was read.  ``mode="rechecked"`` means the original
    row-by-row comparison was re-run, with ``reason`` saying why the fast
    path could not be used (``basis_missing`` / ``warehouse_changed``).
    """

    batch_id: int
    mode: str
    reason: str
    first_mismatch: dict[str, Any] | None = None


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str, detail: Any = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.detail = detail


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _validate_date(value: str) -> str:
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError as exc:
        raise ApiError(422, "bad_date", f"营业日格式应为 YYYY-MM-DD: {value}") from exc


def _validate_store(value: str) -> str:
    value = (value or "").strip()
    if not value:
        raise ApiError(422, "bad_store", "store_code 不能为空")
    return value


def _store_day_status(conn: sqlite3.Connection, biz_date: str, store_code: str) -> str | None:
    row = conn.execute(
        "SELECT status FROM store_days WHERE biz_date = ? AND store_code = ?",
        (biz_date, store_code),
    ).fetchone()
    return row["status"] if row else None


def _require_closed_day(conn: sqlite3.Connection, biz_date: str, store_code: str) -> None:
    status = _store_day_status(conn, biz_date, store_code)
    if status is None:
        raise ApiError(404, "store_day_not_found", f"门店日结不存在: {biz_date}/{store_code}")
    if status != "closed":
        raise ApiError(409, "store_day_open", f"门店日结未关账: {biz_date}/{store_code}")


# ---------------------------------------------------------------------------
# Paging
# ---------------------------------------------------------------------------

_OLD_PAGE_SQL = """
SELECT o.store_code, o.seq_no, o.amount_cents
FROM ledger_old AS o
JOIN store_days AS sd
  ON sd.biz_date = o.biz_date
 AND sd.store_code = o.store_code
 AND sd.status = 'closed'
WHERE o.biz_date = ?
  AND (o.seq_no, o.store_code) > (?, ?)
  {store_filter}
  AND NOT EXISTS (
      SELECT 1
      FROM batches AS b
      WHERE b.biz_date = o.biz_date
        AND b.store_code = o.store_code
        AND b.state IN ('published', 'cleaned')
        AND o.seq_no BETWEEN b.start_seq AND b.end_seq
  )
ORDER BY o.seq_no, o.store_code
LIMIT ?
"""

_LAKE_PAGE_SQL = """
SELECT l.store_code, l.seq_no, l.amount_cents, b.id AS batch_id
FROM ledger_lake AS l
JOIN batches AS b ON b.id = l.batch_id
JOIN store_days AS sd
  ON sd.biz_date = l.biz_date
 AND sd.store_code = l.store_code
 AND sd.status = 'closed'
WHERE l.biz_date = ?
  AND b.state IN ('published', 'cleaned')
  AND (l.seq_no, l.store_code) > (?, ?)
  {store_filter}
ORDER BY l.seq_no, l.store_code
LIMIT ?
"""


def _item(row: sqlite3.Row, source: str, batch_id: int | None = None) -> dict[str, Any]:
    return {
        "store_code": row["store_code"],
        "seq_no": row["seq_no"],
        "amount_cents": row["amount_cents"],
        "source": source,
        "batch_id": batch_id,
    }


def fetch_page(
    conn: sqlite3.Connection,
    *,
    biz_date: str,
    store_code: str | None,
    cursor: CursorPosition,
    page_size: int,
) -> PageResponse:
    biz_date = _validate_date(biz_date)
    if store_code is not None:
        store_code = _validate_store(store_code)
    if cursor.biz_date != biz_date:
        raise ApiError(400, "cursor_mismatch", "cursor 与请求的营业日不一致")
    page_size = max(1, min(page_size, MAX_PAGE_SIZE))
    peek = page_size + 1
    # Synthetic start position: before every real key, including seq_no = 1.
    at_start = cursor.store_code == "" and cursor.seq_no == 0
    if not at_start and store_code is not None and cursor.store_code != store_code:
        raise ApiError(400, "cursor_mismatch", "cursor 与请求的门店不一致")

    old_sql = _OLD_PAGE_SQL.format(store_filter="AND o.store_code = ?" if store_code else "")
    lake_sql = _LAKE_PAGE_SQL.format(store_filter="AND l.store_code = ?" if store_code else "")
    if at_start:
        where = (0, "")
    else:
        where = (cursor.seq_no, cursor.store_code)
    old_params: list[Any] = [biz_date, *where]
    lake_params: list[Any] = [biz_date, *where]
    if store_code is not None:
        old_params.append(store_code)
        lake_params.append(store_code)
    old_params.append(peek)
    lake_params.append(peek)

    # One snapshot for both warehouse reads, so a publish/cleanup committing
    # between the two queries cannot be observed half-way by this page.
    with read_tx(conn):
        old_rows = conn.execute(old_sql, old_params).fetchall()
        lake_rows = conn.execute(lake_sql, lake_params).fetchall()

    merged: list[dict[str, Any]] = []
    i = j = 0
    while (i < len(old_rows) or j < len(lake_rows)) and len(merged) < peek:
        if j >= len(lake_rows):
            merged.append(_item(old_rows[i], "old"))
            i += 1
            continue
        if i >= len(old_rows):
            merged.append(_item(lake_rows[j], "lake", lake_rows[j]["batch_id"]))
            j += 1
            continue
        old, lake = old_rows[i], lake_rows[j]
        old_key = (old["seq_no"], old["store_code"])
        lake_key = (lake["seq_no"], lake["store_code"])
        if old_key == lake_key:
            # Cannot happen when batches shadow old rows atomically; surface it
            # instead of silently dropping one of the two copies.
            raise ApiError(
                500,
                "duplicate_key",
                f"同一流水号同时来自两仓: {old['store_code']}/{old['seq_no']}",
            )
        if old_key < lake_key:
            merged.append(_item(old, "old"))
            i += 1
        else:
            merged.append(_item(lake, "lake", lake["batch_id"]))
            j += 1

    has_more = len(merged) > page_size
    items = merged[:page_size]
    next_cursor = None
    if has_more and items:
        last = items[-1]
        next_cursor = encode_cursor(
            CursorPosition(
                biz_date=biz_date,
                store_code=last["store_code"],
                seq_no=last["seq_no"],
            ),
            cursor_fingerprint(biz_date, store_code),
        )

    sources = sorted({entry["source"] for entry in items})
    return PageResponse(
        items=[EntryOut(biz_date=biz_date, **entry) for entry in items],
        page=PageMeta(
            count=len(items),
            has_more=has_more,
            next_cursor=next_cursor,
            sources=sources,
        ),
    )


# ---------------------------------------------------------------------------
# Migration
# ---------------------------------------------------------------------------


def _old_map(
    conn: sqlite3.Connection, biz_date: str, store_code: str, start: int, end: int
) -> dict[int, int]:
    rows = conn.execute(
        """
        SELECT seq_no, amount_cents FROM ledger_old
        WHERE biz_date = ? AND store_code = ? AND seq_no BETWEEN ? AND ?
        ORDER BY seq_no
        """,
        (biz_date, store_code, start, end),
    ).fetchall()
    return {row["seq_no"]: row["amount_cents"] for row in rows}


def _lake_map(conn: sqlite3.Connection, batch_id: int) -> dict[int, int]:
    rows = conn.execute(
        "SELECT seq_no, amount_cents FROM ledger_lake WHERE batch_id = ? ORDER BY seq_no",
        (batch_id,),
    ).fetchall()
    return {row["seq_no"]: row["amount_cents"] for row in rows}


def _diff(
    old: dict[int, int], lake: dict[int, int]
) -> dict[str, Any] | None:
    """First difference by serial number, or None when the copies are identical."""
    for seq in sorted(set(old) | set(lake)):
        old_amt = old.get(seq)
        lake_amt = lake.get(seq)
        if old_amt != lake_amt:
            return {"seq_no": seq, "old": old_amt, "lake": lake_amt}
    return None


def _compare(
    conn: sqlite3.Connection, batch: sqlite3.Row
) -> tuple[dict[int, int], dict[int, int], dict[str, Any] | None]:
    old = _old_map(
        conn, batch["biz_date"], batch["store_code"], batch["start_seq"], batch["end_seq"]
    )
    lake = _lake_map(conn, batch["id"])
    return old, lake, _diff(old, lake)


# ---------------------------------------------------------------------------
# Change journal / publish fast path
# ---------------------------------------------------------------------------
#
# The triggers in db.SCHEMA append one row per affected key to
# ``warehouse_change_log`` for every committed I/U/D on ledger_old or
# ledger_lake, regardless of which connection issued it (the service, a
# concurrent API request, or an operator correcting SQLite directly).  A batch
# records the journal's high-water id at its last successful check; the
# publish gate only has to look for journal rows past that watermark whose
# key falls inside the interval.  The check runs inside ``BEGIN IMMEDIATE`` so
# the watermark test and the state flip are one atomic switch decision: no
# correction committing after the gate can be missed.


def _current_log_seq(conn: sqlite3.Connection) -> int:
    return int(
        conn.execute(
            "SELECT COALESCE(MAX(id), 0) AS m FROM warehouse_change_log"
        ).fetchone()["m"]
    )


def _segment_change(
    conn: sqlite3.Connection, batch: sqlite3.Row, basis_seq: int
) -> sqlite3.Row | None:
    """First journal entry past the watermark touching this interval's keys.

    Key-scoped, so inserts/updates/deletes of *other* ranges -- including a
    neighbouring segment's publish lake delivery or its old-copy cleanup --
    never invalidate this batch's cached conclusion.
    """
    return conn.execute(
        """
        SELECT id, warehouse, op, biz_date, store_code, seq_no
        FROM warehouse_change_log
        WHERE id > ?
          AND biz_date = ?
          AND store_code = ?
          AND seq_no BETWEEN ? AND ?
        ORDER BY id
        LIMIT 1
        """,
        (
            basis_seq,
            batch["biz_date"],
            batch["store_code"],
            batch["start_seq"],
            batch["end_seq"],
        ),
    ).fetchone()


def _record_check(
    conn: sqlite3.Connection,
    batch_id: int,
    state: str,
    old: dict[int, int],
    lake: dict[int, int],
    mismatch: dict[str, Any] | None,
    reason: str | None,
    basis_seq: int | None = None,
) -> None:
    conn.execute(
        """
        UPDATE batches
        SET state = ?, old_rows = ?, old_sum_cents = ?,
            lake_rows = ?, lake_sum_cents = ?, first_mismatch = ?, reason = ?,
            basis_log_seq = ?
        WHERE id = ?
        """,
        (
            state,
            len(old),
            sum(old.values()),
            len(lake),
            sum(lake.values()),
            json.dumps(mismatch, ensure_ascii=False) if mismatch else None,
            reason,
            basis_seq,
            batch_id,
        ),
    )


def _verification_response(batch: sqlite3.Row, mismatch: dict[str, Any] | None) -> VerifyResponse:
    return VerifyResponse(
        id=batch["id"],
        biz_date=batch["biz_date"],
        store_code=batch["store_code"],
        start_seq=batch["start_seq"],
        end_seq=batch["end_seq"],
        state=batch["state"],
        reason=batch["reason"],
        old_rows=batch["old_rows"],
        old_sum_cents=batch["old_sum_cents"],
        lake_rows=batch["lake_rows"],
        lake_sum_cents=batch["lake_sum_cents"],
        first_mismatch=mismatch,
    )


def _batch_out(row: sqlite3.Row) -> BatchOut:
    return BatchOut(
        id=row["id"],
        biz_date=row["biz_date"],
        store_code=row["store_code"],
        start_seq=row["start_seq"],
        end_seq=row["end_seq"],
        state=row["state"],
        rows=row["lake_rows"],
        sum_cents=row["lake_sum_cents"],
        reason=row["reason"],
        created_at=row["created_at"],
        published_at=row["published_at"],
    )


def _get_batch(conn: sqlite3.Connection, batch_id: int) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM batches WHERE id = ?", (batch_id,)).fetchone()
    if row is None:
        raise ApiError(404, "batch_not_found", f"批次不存在: {batch_id}")
    return row


def create_batch(conn: sqlite3.Connection, req: BatchRequest) -> VerifyResponse:
    """Accept a lakehouse copy for one closed serial interval and verify it.

    The copy is staged in ``ledger_lake`` and compared row by row (serial *and*
    integer-cent amount) against the old warehouse.  On success the batch is
    ``verified`` and may be published; otherwise it is ``mismatch`` and the
    interval keeps serving from the old warehouse.
    """
    biz_date = _validate_date(req.biz_date)
    store_code = _validate_store(req.store_code)
    if req.seq_end < req.seq_start:
        raise ApiError(422, "bad_range", "seq_end 不能小于 seq_start")
    if req.seq_end - req.seq_start + 1 > MAX_RANGE:
        raise ApiError(422, "bad_range", "区间过大")

    with write_tx(conn):
        _require_closed_day(conn, biz_date, store_code)
        overlap = conn.execute(
            """
            SELECT id, state FROM batches
            WHERE biz_date = ? AND store_code = ?
              AND state <> 'mismatch'
              AND start_seq <= ? AND end_seq >= ?
            LIMIT 1
            """,
            (biz_date, store_code, req.seq_end, req.seq_start),
        ).fetchone()
        if overlap is not None:
            raise ApiError(
                409,
                "range_overlap",
                f"与已有批次 {overlap['id']} ({overlap['state']}) 区间重叠",
            )

        if req.rows is None:
            # Dev convenience: the lakehouse delivered a copy that matches the
            # old warehouse snapshot at delivery time.  It is still verified
            # independently below, so a later old-warehouse mutation is caught.
            lake: dict[int, int] = _old_map(
                conn, biz_date, store_code, req.seq_start, req.seq_end
            )
        else:
            lake = {}
            for entry in req.rows:
                if not (req.seq_start <= entry.seq_no <= req.seq_end):
                    raise ApiError(
                        422, "row_out_of_range", f"流水号 {entry.seq_no} 不在交付区间内"
                    )
                if entry.seq_no in lake:
                    raise ApiError(422, "duplicate_seq", f"流水号重复: {entry.seq_no}")
                lake[entry.seq_no] = entry.amount_cents

        old = _old_map(conn, biz_date, store_code, req.seq_start, req.seq_end)
        if not old:
            raise ApiError(422, "empty_range", "区间内没有旧仓已关账流水")
        if not lake:
            raise ApiError(422, "empty_range", "湖仓交付副本为空")

        # A mismatched batch never serves, so a re-delivery may replace its
        # staged lake rows for the same interval.
        conn.execute(
            """
            DELETE FROM ledger_lake
            WHERE biz_date = ? AND store_code = ? AND seq_no BETWEEN ? AND ?
              AND batch_id IN (
                  SELECT id FROM batches
                  WHERE biz_date = ? AND store_code = ? AND state = 'mismatch'
              )
            """,
            (biz_date, store_code, req.seq_start, req.seq_end, biz_date, store_code),
        )

        cur = conn.execute(
            """
            INSERT INTO batches
                (biz_date, store_code, start_seq, end_seq, state,
                 old_rows, old_sum_cents, lake_rows, lake_sum_cents, created_at)
            VALUES (?, ?, ?, ?, 'pending', ?, ?, ?, ?, ?)
            """,
            (
                biz_date,
                store_code,
                req.seq_start,
                req.seq_end,
                len(old),
                sum(old.values()),
                len(lake),
                sum(lake.values()),
                _now(),
            ),
        )
        batch_id = int(cur.lastrowid)
        conn.executemany(
            """
            INSERT INTO ledger_lake (biz_date, store_code, seq_no, amount_cents, batch_id)
            VALUES (?, ?, ?, ?, ?)
            """,
            [
                (biz_date, store_code, seq, amt, batch_id)
                for seq, amt in sorted(lake.items())
            ],
        )
        mismatch = _diff(old, lake)
        state = "verified" if mismatch is None else "mismatch"
        reason = None if mismatch is None else "逐笔核对不一致，该段继续读旧仓"
        # Capture the journal high-water mark AFTER staging this delivery's
        # own lake rows: their trigger entries are at or below this seq and
        # must not count as later changes at publish time.
        _record_check(
            conn, batch_id, state, old, lake, mismatch, reason,
            basis_seq=_current_log_seq(conn),
        )
        batch = _get_batch(conn, batch_id)
        return _verification_response(batch, mismatch)


def verify_batch(conn: sqlite3.Connection, batch_id: int) -> VerifyResponse:
    """Re-run the row-level check against the current old-warehouse snapshot."""
    with write_tx(conn):
        batch = _get_batch(conn, batch_id)
        if batch["state"] in ACTIVE_STATES:
            raise ApiError(409, "batch_active", f"批次已供数，状态为 {batch['state']}")
        old, lake, mismatch = _compare(conn, batch)
        state = "verified" if mismatch is None else "mismatch"
        reason = None if mismatch is None else "逐笔核对不一致，该段继续读旧仓"
        # A passing re-check is a fresh conclusion; re-arm the publish fast
        # path with the current journal watermark.
        _record_check(
            conn, batch_id, state, old, lake, mismatch, reason,
            basis_seq=_current_log_seq(conn),
        )
        batch = _get_batch(conn, batch_id)
        return _verification_response(batch, mismatch)


def publish_batch(
    conn: sqlite3.Connection,
    batch_id: int,
    checks: list[PublishCheck] | None = None,
) -> BatchOut:
    """Switch one interval to the lakehouse.

    Fast path (the publish-API optimisation): when the batch carries a journal
    watermark from its last successful row-level check and the change journal
    has no committed I/U/D on this interval's keys in either warehouse past
    that watermark, the original conclusion is still valid at the switch
    instant.  We publish that conclusion -- receipt counts and amounts come
    from the recorded check -- without reading ``ledger_old`` or
    ``ledger_lake`` detail rows.

    Otherwise the original criteria are re-applied with full two-warehouse
    reads: a legacy batch without a basis (e.g. a row left by the previous
    release on the persisted volume), or a journal hit proving the segment
    changed (including an operator's direct SQLite correction).  A failed
    re-check records the first mismatch, commits the ``mismatch`` state and
    raises 409; the interval keeps serving from the old warehouse.

    The journal probe and the state flip happen in one ``BEGIN IMMEDIATE``
    transaction, so a correction that commits concurrently is either visible
    to the probe (-> re-check) or lands after the switch (the conclusion was
    valid when adopted).
    """
    failure: dict[str, Any] | None = None
    decision: PublishCheck | None = None
    result: BatchOut | None = None
    with write_tx(conn):
        batch = _get_batch(conn, batch_id)
        if batch["state"] in ACTIVE_STATES:
            raise ApiError(409, "batch_active", f"批次已供数，状态为 {batch['state']}")
        if batch["state"] != "verified":
            raise ApiError(
                409,
                "batch_not_verified",
                f"批次 {batch_id} 尚未通过核对（当前 {batch['state']}）",
            )

        basis_seq = batch["basis_log_seq"]
        change = (
            None
            if basis_seq is None
            else _segment_change(conn, batch, int(basis_seq))
        )

        if basis_seq is not None and change is None:
            # ---- Fast path: adopt the recorded conclusion, skip detail reads.
            conn.execute(
                "UPDATE batches SET state = 'published', published_at = ? WHERE id = ?",
                (_now(), batch_id),
            )
            result = _batch_out(_get_batch(conn, batch_id))
            decision = PublishCheck(batch_id, "cached", "unchanged_since_last_check")
        else:
            # ---- Slow path: re-check both warehouses with the original rules.
            if basis_seq is None:
                why = "basis_missing"
            else:
                why = (
                    f"warehouse_changed:{change['warehouse']}:"
                    f"{change['op']}:seq{change['seq_no']}"
                )
            old, lake, mismatch = _compare(conn, batch)
            if mismatch is not None:
                reason = "发布前复核不一致，该段继续读旧仓"
                _record_check(
                    conn, batch_id, "mismatch", old, lake, mismatch, reason,
                    basis_seq=_current_log_seq(conn),
                )
                failure = {"batch_id": batch_id, "mismatch": mismatch}
                decision = PublishCheck(batch_id, "rechecked", f"{why};mismatch", mismatch)
            else:
                # The fresh comparison is the conclusion adopted this time:
                # persist its counts/sums and re-arm the watermark, then flip.
                _record_check(
                    conn, batch_id, "verified", old, lake, None, None,
                    basis_seq=_current_log_seq(conn),
                )
                conn.execute(
                    "UPDATE batches SET state = 'published', published_at = ? WHERE id = ?",
                    (_now(), batch_id),
                )
                result = _batch_out(_get_batch(conn, batch_id))
                decision = PublishCheck(batch_id, "rechecked", why)

    if checks is not None and decision is not None:
        checks.append(decision)
    if failure is not None:
        raise ApiError(
            409,
            "verify_failed",
            "发布前复核不一致，该段继续读旧仓",
            detail=failure,
        )
    assert result is not None
    return result


def publish_batches(
    conn: sqlite3.Connection,
    req: PublishRequest,
    checks: list[PublishCheck] | None = None,
) -> list[BatchOut]:
    biz_date = _validate_date(req.biz_date)
    if not req.batches:
        raise ApiError(422, "empty_batches", "batches 不能为空")
    ids: list[int] = []
    for ref in req.batches:
        store = _validate_store(ref.store_code)
        row = conn.execute(
            """
            SELECT id FROM batches
            WHERE biz_date = ? AND store_code = ? AND start_seq = ? AND end_seq = ?
            ORDER BY id DESC LIMIT 1
            """,
            (biz_date, store, ref.start_seq, ref.end_seq),
        ).fetchone()
        if row is None:
            raise ApiError(
                404,
                "batch_not_found",
                f"找不到批次 {biz_date}/{store}/{ref.start_seq}-{ref.end_seq}",
            )
        ids.append(row["id"])
    # One short transaction per range: a later failure cannot un-publish or
    # partially apply an earlier one.  Each range independently takes the
    # cached skip or the full re-check path.
    return [publish_batch(conn, batch_id, checks) for batch_id in ids]


def cleanup_old_copies(conn: sqlite3.Connection, req: CleanupRequest) -> CleanupResponse:
    """Delete old-warehouse rows behind published lake batches.

    Safe at any time: active lake batches shadow those rows, so removing them
    changes neither an in-flight cursor nor a new page.  Cursors never have to
    be drained first.
    """
    biz_date = _validate_date(req.biz_date)
    cleaned: list[dict[str, Any]] = []
    with write_tx(conn):
        # 'cleaned' is included so a retried cleanup is idempotent: there is
        # nothing left to delete, and the response still reports the range.
        sql = "SELECT * FROM batches WHERE biz_date = ? AND state IN ('published', 'cleaned')"
        params: list[Any] = [biz_date]
        if req.batch_id is not None:
            sql += " AND id = ?"
            params.append(req.batch_id)
        sql += " ORDER BY store_code, start_seq, id"
        batches = conn.execute(sql, params).fetchall()
        if req.batch_id is not None and not batches:
            existing = conn.execute(
                "SELECT state FROM batches WHERE id = ?", (req.batch_id,)
            ).fetchone()
            if existing is None:
                raise ApiError(404, "batch_not_found", f"批次不存在: {req.batch_id}")
            raise ApiError(
                409,
                "batch_not_published",
                f"批次 {req.batch_id} 未处于已供数状态（{existing['state']}），不能清理旧副本",
            )
        for batch in batches:
            if batch["state"] == "cleaned":
                deleted = 0
            else:
                cur = conn.execute(
                    """
                    DELETE FROM ledger_old
                    WHERE biz_date = ? AND store_code = ? AND seq_no BETWEEN ? AND ?
                    """,
                    (
                        batch["biz_date"],
                        batch["store_code"],
                        batch["start_seq"],
                        batch["end_seq"],
                    ),
                )
                deleted = cur.rowcount
                conn.execute(
                    "UPDATE batches SET state = 'cleaned', cleaned_at = ? WHERE id = ?",
                    (_now(), batch["id"]),
                )
            cleaned.append(
                {
                    "batch_id": batch["id"],
                    "store_code": batch["store_code"],
                    "start_seq": batch["start_seq"],
                    "end_seq": batch["end_seq"],
                    "old_rows_deleted": deleted,
                }
            )
    return CleanupResponse(
        biz_date=biz_date,
        cleaned=cleaned,
        total_rows_deleted=sum(c["old_rows_deleted"] for c in cleaned),
        note="旧仓副本已删除；湖仓副本继续供数，分页游标不受影响",
    )


def list_batches(
    conn: sqlite3.Connection, biz_date: str, store_code: str | None
) -> list[BatchOut]:
    biz_date = _validate_date(biz_date)
    sql = "SELECT * FROM batches WHERE biz_date = ?"
    params: list[Any] = [biz_date]
    if store_code:
        sql += " AND store_code = ?"
        params.append(_validate_store(store_code))
    sql += " ORDER BY store_code, start_seq, id"
    return [_batch_out(row) for row in conn.execute(sql, params).fetchall()]
