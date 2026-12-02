"""Request/response models.

All amounts are integer cents (分). Business amounts are never converted to
floats anywhere in the service.
"""
from __future__ import annotations

import base64
import binascii
import hashlib
import json
from typing import Literal

from pydantic import BaseModel, Field, StrictInt, StrictStr

# Both states actively serve lake rows and shadow the old copy.
ACTIVE_STATES = ("published", "cleaned")


class EntryOut(BaseModel):
    biz_date: str
    store_code: str
    seq_no: int
    amount_cents: int
    source: Literal["old", "lake"]
    batch_id: int | None = None


class PageMeta(BaseModel):
    count: int
    has_more: bool
    next_cursor: str | None = None
    sources: list[str] = Field(default_factory=list)


class PageResponse(BaseModel):
    items: list[EntryOut]
    page: PageMeta


class CursorPosition(BaseModel):
    biz_date: str
    store_code: str
    seq_no: int


class CursorDecodeError(ValueError):
    pass


def encode_cursor(pos: CursorPosition, fingerprint: str) -> str:
    payload = {
        "v": 1,
        "d": pos.biz_date,
        "s": pos.store_code,
        "q": pos.seq_no,
        "f": fingerprint,
    }
    raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def decode_cursor(token: str) -> tuple[CursorPosition, str]:
    try:
        padded = token + "=" * (-len(token) % 4)
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        data = json.loads(raw)
        pos = CursorPosition(
            biz_date=str(data["d"]),
            store_code=str(data["s"]),
            seq_no=int(data["q"]),
        )
        fingerprint = str(data["f"])
    except (ValueError, KeyError, TypeError, binascii.Error, UnicodeDecodeError) as exc:
        raise CursorDecodeError("cursor 无法解析") from exc
    if data.get("v") != 1:
        raise CursorDecodeError("cursor 版本不支持")
    return pos, fingerprint


def cursor_fingerprint(biz_date: str | None, store_code: str | None) -> str:
    raw = json.dumps([biz_date, store_code], separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


class LakeRowIn(BaseModel):
    seq_no: StrictInt = Field(gt=0)
    # StrictInt: a fractional value would silently truncate a cents amount.
    amount_cents: StrictInt


class BatchRequest(BaseModel):
    biz_date: StrictStr
    store_code: StrictStr
    seq_start: StrictInt = Field(gt=0)
    seq_end: StrictInt = Field(gt=0)
    # Optional copy delivered by the lakehouse.  When omitted, the service uses
    # the current old-warehouse snapshot as the delivered copy (dev convenience)
    # and still verifies row by row.
    rows: list[LakeRowIn] | None = None


class BatchRef(BaseModel):
    store_code: StrictStr
    start_seq: StrictInt
    end_seq: StrictInt


class PublishRequest(BaseModel):
    biz_date: StrictStr
    batches: list[BatchRef]


class BatchOut(BaseModel):
    id: int
    biz_date: str
    store_code: str
    start_seq: int
    end_seq: int
    state: str
    rows: int | None = None
    sum_cents: int | None = None
    reason: str | None = None
    created_at: str | None = None
    published_at: str | None = None


class BatchListResponse(BaseModel):
    items: list[BatchOut]


class CleanupRequest(BaseModel):
    biz_date: StrictStr
    batch_id: int | None = None


class BatchCleanupOut(BaseModel):
    batch_id: int
    store_code: str
    start_seq: int
    end_seq: int
    old_rows_deleted: int


class CleanupResponse(BaseModel):
    biz_date: str
    cleaned: list[BatchCleanupOut]
    total_rows_deleted: int
    note: str


class VerifyResponse(BaseModel):
    id: int
    biz_date: str
    store_code: str
    start_seq: int
    end_seq: int
    state: str
    reason: str | None = None
    old_rows: int
    old_sum_cents: int
    lake_rows: int
    lake_sum_cents: int
    first_mismatch: dict | None = None
