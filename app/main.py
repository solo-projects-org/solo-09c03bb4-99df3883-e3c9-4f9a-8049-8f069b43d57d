"""FastAPI application: paging API + lakehouse migration endpoints."""
from __future__ import annotations

import os
import sqlite3
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import FastAPI, Query, Request, Response
from fastapi.responses import JSONResponse

from . import service
from .db import connect, init_db
from .models import (
    BatchListResponse,
    BatchOut,
    BatchRequest,
    CleanupRequest,
    CleanupResponse,
    CursorDecodeError,
    CursorPosition,
    PageResponse,
    PublishRequest,
    VerifyResponse,
    cursor_fingerprint,
    decode_cursor,
)
from .service import ApiError, DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE

DB_PATH = os.environ.get("SETTLEMENT_DB", "/data/settlement.db")


def _error(request: Request, status: int, code: str, message: str, detail=None) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        content={"error": {"code": code, "message": message, "detail": detail}},
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    init_db(DB_PATH)
    yield


app = FastAPI(
    title="门店日结取数 API",
    version="1.1.0",
    description=(
        "按流水号升序分页读取已关账门店日结。取数在旧仓与湖仓之间无缝切换："
        "湖仓副本必须与旧仓逐笔核对（流水号与金额分）一致才切换，"
        "核对失败的区间继续读旧仓；旧仓副本清理不影响进行中的游标。"
    ),
    lifespan=lifespan,
)


@app.exception_handler(ApiError)
async def api_error_handler(request: Request, exc: ApiError) -> JSONResponse:
    return _error(request, exc.status, exc.code, exc.message, exc.detail)


def get_conn() -> sqlite3.Connection:
    return connect(DB_PATH)


@app.get("/healthz")
def healthz() -> dict:
    return {"ok": True}


@app.get(
    "/api/v1/settlements",
    response_model=PageResponse,
    summary="分页取已关账门店日结（按流水号升序）",
)
def list_settlements(
    biz_date: Annotated[str, Query(description="营业日 YYYY-MM-DD")],
    cursor: Annotated[str | None, Query(description="上一页返回的 next_cursor")] = None,
    store_code: Annotated[str | None, Query(description="可选，限定门店")] = None,
    page_size: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = DEFAULT_PAGE_SIZE,
) -> PageResponse:
    fingerprint = cursor_fingerprint(biz_date, store_code)
    if cursor:
        try:
            pos, cursor_fp = decode_cursor(cursor)
        except CursorDecodeError as exc:
            raise ApiError(400, "bad_cursor", str(exc)) from exc
        if cursor_fp != fingerprint:
            raise ApiError(400, "cursor_mismatch", "cursor 与请求参数不匹配")
        if pos.biz_date != biz_date:
            raise ApiError(400, "cursor_mismatch", "cursor 与请求的营业日不一致")
        at_start = pos.store_code == "" and pos.seq_no == 0
        if not at_start and store_code is not None and pos.store_code != store_code:
            raise ApiError(400, "cursor_mismatch", "cursor 与请求的门店不一致")
    else:
        # Position (0, "") sorts before every real key, including seq_no = 1.
        pos = CursorPosition(biz_date=biz_date, store_code="", seq_no=0)

    conn = get_conn()
    try:
        return service.fetch_page(
            conn,
            biz_date=biz_date,
            store_code=store_code,
            cursor=pos,
            page_size=page_size,
        )
    finally:
        conn.close()


@app.post(
    "/api/v1/migration/batches",
    response_model=VerifyResponse,
    status_code=201,
    summary="接收湖仓区间副本并逐笔核对（不立即切换）",
)
def create_batch(req: BatchRequest) -> VerifyResponse:
    conn = get_conn()
    try:
        return service.create_batch(conn, req)
    finally:
        conn.close()


@app.post(
    "/api/v1/migration/batches/{batch_id}/verify",
    response_model=VerifyResponse,
    summary="重新核对指定批次",
)
def verify_batch(batch_id: int) -> VerifyResponse:
    conn = get_conn()
    try:
        return service.verify_batch(conn, batch_id)
    finally:
        conn.close()


@app.post(
    "/api/v1/migration/batches/{batch_id}/publish",
    response_model=BatchOut,
    summary="核对通过后切换该区间到湖仓供数",
)
def publish_batch(batch_id: int, response: Response) -> BatchOut:
    conn = get_conn()
    checks: list[service.PublishCheck] = []
    try:
        result = service.publish_batch(conn, batch_id, checks)
    finally:
        conn.close()
    # Observability only; the receipt body/format is unchanged.  "cached"
    # means the two detail reads were skipped and the stored conclusion was
    # adopted; "rechecked" means the full row-level comparison was re-run.
    if checks:
        decision = checks[0]
        response.headers["X-Migration-Publish-Check"] = decision.mode
        response.headers["X-Migration-Publish-Reason"] = decision.reason
    return result


@app.post(
    "/api/v1/migration/publish",
    response_model=list[BatchOut],
    summary="按区间引用批量切换（逐区间独立事务）",
)
def publish_batches(req: PublishRequest, response: Response) -> list[BatchOut]:
    conn = get_conn()
    checks: list[service.PublishCheck] = []
    try:
        result = service.publish_batches(conn, req, checks)
    finally:
        conn.close()
    if checks:
        response.headers["X-Migration-Publish-Checks"] = ",".join(
            decision.mode for decision in checks
        )
        response.headers["X-Migration-Publish-Cached"] = str(
            sum(decision.mode == "cached" for decision in checks)
        )
        response.headers["X-Migration-Publish-Rechecked"] = str(
            sum(decision.mode == "rechecked" for decision in checks)
        )
    return result


@app.post(
    "/api/v1/migration/cleanup",
    response_model=CleanupResponse,
    summary="清理已切换区间的旧仓副本（无需等游标读完）",
)
def cleanup(req: CleanupRequest) -> CleanupResponse:
    conn = get_conn()
    try:
        return service.cleanup_old_copies(conn, req)
    finally:
        conn.close()


@app.get(
    "/api/v1/migration/batches",
    response_model=BatchListResponse,
    summary="查看某营业日的批次状态",
)
def batches(
    biz_date: Annotated[str, Query(description="营业日 YYYY-MM-DD")],
    store_code: Annotated[str | None, Query()] = None,
) -> BatchListResponse:
    conn = get_conn()
    try:
        return BatchListResponse(items=service.list_batches(conn, biz_date, store_code))
    finally:
        conn.close()
