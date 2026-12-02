"""SQLite storage layer: schema, connections, transactions.

The database holds two copies of settlement rows:

* ``ledger_old``  -- old warehouse, the source of truth until a lake copy of a
  sequence range has been verified and published.
* ``ledger_lake`` -- serving copy delivered by the lakehouse, grouped by batch.

Rows are keyed by (business date, store, sequence number) and amounts are
integer cents.  Business data is never routed through floats.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager

SCHEMA_VERSION = "1"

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
    created_at    TEXT    NOT NULL,
    published_at  TEXT,
    cleaned_at    TEXT
);

CREATE INDEX IF NOT EXISTS idx_batches_range
    ON batches (biz_date, store_code, start_seq, end_seq);
CREATE INDEX IF NOT EXISTS idx_batches_state ON batches (state);
"""


def connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=15, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 15000")
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


_INITIALIZED: set[str] = set()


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
        conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES ('schema_version', ?)",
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
