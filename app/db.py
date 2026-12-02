"""SQLite storage layer: schema, connections, transactions.

The database holds two copies of settlement rows:

* ``ledger_old``  -- old warehouse, the source of truth until a lake copy of a
  sequence range has been verified and published.
* ``ledger_lake`` -- serving copy delivered by the lakehouse, grouped by batch.

Rows are keyed by (business date, store, sequence number) and amounts are
integer cents.  Business data is never routed through floats.

Publish fast path
-----------------
Every committed insert/update/delete on either detail table is recorded by
SQLite triggers in ``warehouse_change_log``.  Because the triggers are schema
objects they also fire for corrections made directly with the ``sqlite3`` CLI
or any other connection -- not only for writes issued by this service.  A
batch stores ``basis_log_seq``, the journal high-water mark at its last
successful row-level check.  At publish the service only asks the journal
whether this interval's keys have any entry past that watermark; if not, the
stored verification conclusion is reused and the two detail tables are not
read.  A missing watermark (a batch created by an older release against the
persisted volume) or any journal hit forces the original full re-check.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager

SCHEMA_VERSION = "2"

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS store_days (
    biz_date   TEXT NOT NULL,
    store_code TEXT NOT NULL,
    status     TEXT NOT NULL CHECK (status IN ('closed', 'open')),
    PRIMARY KEY (biz_date, store_code)
);

CREATE TABLE IF NOT EXISTS ledger_old (
    biz_date     TEXT    NOT NULL,
    store_code   TEXT    NOT NULL,
    seq_no       INTEGER NOT NULL,
    amount_cents INTEGER NOT NULL,
    PRIMARY KEY (biz_date, store_code, seq_no)
);

CREATE INDEX IF NOT EXISTS idx_old_page
    ON ledger_old (biz_date, store_code, seq_no);

CREATE TABLE IF NOT EXISTS ledger_lake (
    biz_date     TEXT    NOT NULL,
    store_code   TEXT    NOT NULL,
    seq_no       INTEGER NOT NULL,
    amount_cents INTEGER NOT NULL,
    batch_id     INTEGER NOT NULL REFERENCES batches(id),
    PRIMARY KEY (biz_date, store_code, seq_no)
);

CREATE INDEX IF NOT EXISTS idx_lake_batch ON ledger_lake (batch_id);

CREATE TABLE IF NOT EXISTS batches (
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
    -- Change-journal high-water mark (warehouse_change_log.id) captured at the
    -- last successful row-level check.  NULL means the batch has no usable
    -- skip basis (e.g. created by the previous release on the persisted
    -- volume); publish then runs the full comparison.
    basis_log_seq INTEGER,
    created_at    TEXT    NOT NULL,
    published_at  TEXT,
    cleaned_at    TEXT
);

CREATE INDEX IF NOT EXISTS idx_batches_range
    ON batches (biz_date, store_code, start_seq, end_seq);
CREATE INDEX IF NOT EXISTS idx_batches_state ON batches (state);

-- Row-level change journal for the two detail warehouses.  One row per
-- affected key per DML statement (an UPDATE records both the old and the new
-- key, so a serial number moved inside/across the interval is still seen).
-- Triggers fire for every connection, including operations writing SQLite
-- directly, so the publish gate cannot be bypassed by an out-of-band fix.
CREATE TABLE IF NOT EXISTS warehouse_change_log (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    warehouse  TEXT    NOT NULL CHECK (warehouse IN ('old', 'lake')),
    biz_date   TEXT    NOT NULL,
    store_code TEXT    NOT NULL,
    seq_no     INTEGER NOT NULL,
    op         TEXT    NOT NULL CHECK (op IN ('I', 'U', 'D')),
    changed_at TEXT    NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_wcl_segment
    ON warehouse_change_log (biz_date, store_code, seq_no);

CREATE TRIGGER IF NOT EXISTS trg_ledger_old_ai AFTER INSERT ON ledger_old
BEGIN
    INSERT INTO warehouse_change_log (warehouse, biz_date, store_code, seq_no, op, changed_at)
    VALUES ('old', NEW.biz_date, NEW.store_code, NEW.seq_no, 'I', datetime('now'));
END;

CREATE TRIGGER IF NOT EXISTS trg_ledger_old_au AFTER UPDATE ON ledger_old
BEGIN
    INSERT INTO warehouse_change_log (warehouse, biz_date, store_code, seq_no, op, changed_at)
    VALUES ('old', OLD.biz_date, OLD.store_code, OLD.seq_no, 'U', datetime('now'));
    INSERT INTO warehouse_change_log (warehouse, biz_date, store_code, seq_no, op, changed_at)
    VALUES ('old', NEW.biz_date, NEW.store_code, NEW.seq_no, 'U', datetime('now'));
END;

CREATE TRIGGER IF NOT EXISTS trg_ledger_old_ad AFTER DELETE ON ledger_old
BEGIN
    INSERT INTO warehouse_change_log (warehouse, biz_date, store_code, seq_no, op, changed_at)
    VALUES ('old', OLD.biz_date, OLD.store_code, OLD.seq_no, 'D', datetime('now'));
END;

CREATE TRIGGER IF NOT EXISTS trg_ledger_lake_ai AFTER INSERT ON ledger_lake
BEGIN
    INSERT INTO warehouse_change_log (warehouse, biz_date, store_code, seq_no, op, changed_at)
    VALUES ('lake', NEW.biz_date, NEW.store_code, NEW.seq_no, 'I', datetime('now'));
END;

CREATE TRIGGER IF NOT EXISTS trg_ledger_lake_au AFTER UPDATE ON ledger_lake
BEGIN
    INSERT INTO warehouse_change_log (warehouse, biz_date, store_code, seq_no, op, changed_at)
    VALUES ('lake', OLD.biz_date, OLD.store_code, OLD.seq_no, 'U', datetime('now'));
    INSERT INTO warehouse_change_log (warehouse, biz_date, store_code, seq_no, op, changed_at)
    VALUES ('lake', NEW.biz_date, NEW.store_code, NEW.seq_no, 'U', datetime('now'));
END;

CREATE TRIGGER IF NOT EXISTS trg_ledger_lake_ad AFTER DELETE ON ledger_lake
BEGIN
    INSERT INTO warehouse_change_log (warehouse, biz_date, store_code, seq_no, op, changed_at)
    VALUES ('lake', OLD.biz_date, OLD.store_code, OLD.seq_no, 'D', datetime('now'));
END;
"""


def connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=15, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 15000")
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


_INITIALIZED: set[str] = set()


def _migrate(conn: sqlite3.Connection) -> None:
    """Bring a database created by an older release up to the current schema.

    ``CREATE TABLE IF NOT EXISTS`` cannot add columns to an existing table, so
    the watermark column is added explicitly when missing.  The change log
    table and its triggers are created by ``SCHEMA`` above.
    """
    batch_cols = {row["name"] for row in conn.execute("PRAGMA table_info(batches)")}
    if batch_cols and "basis_log_seq" not in batch_cols:
        conn.execute("ALTER TABLE batches ADD COLUMN basis_log_seq INTEGER")


def init_db(db_path: str) -> None:
    """Create the schema once per process.

    WAL is a persistent database property, so it is part of this one-time
    initialisation rather than being reset on every connection.
    """
    if db_path in _INITIALIZED:
        return
    conn = connect(db_path)
    try:
        # WAL lets readers keep a stable snapshot while a migration/cleanup
        # transaction commits, which is what makes cursor continuation safe.
        conn.execute("PRAGMA journal_mode = WAL")
        conn.executescript(SCHEMA)
        _migrate(conn)
        conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('schema_version', ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (SCHEMA_VERSION,),
        )
    finally:
        conn.close()
    _INITIALIZED.add(db_path)


@contextmanager
def read_tx(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """A single snapshot covering both warehouse reads of one page."""
    conn.execute("BEGIN")
    try:
        yield conn
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")


@contextmanager
def write_tx(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")
