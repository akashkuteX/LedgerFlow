"""Turn every failure into the documented error body, without database details."""

from __future__ import annotations

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from starlette.exceptions import HTTPException

from ledgerflow.domain.errors import LedgerError


def error_response(error: LedgerError, detail: object = None) -> JSONResponse:
    body: dict[str, object] = {"code": error.code, "message": error.message}
    if detail:
        body["detail"] = detail
    response = JSONResponse({"error": body}, status_code=error.status)
    if error.status == 503:
        response.headers["Retry-After"] = "1"
    if error.status == 401:
        response.headers["WWW-Authenticate"] = "Bearer"
    if error.replayed:
        response.headers["Idempotent-Replay"] = "true"
    return response


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(LedgerError)
    async def ledger_error(_: Request, exc: LedgerError) -> JSONResponse:
        return error_response(exc)

    @app.exception_handler(RequestValidationError)
    async def invalid(_: Request, exc: RequestValidationError) -> JSONResponse:
        # Say which field and why, but never echo the submitted value.
        detail = [{"field": ".".join(map(str, e["loc"])), "reason": e["msg"]} for e in exc.errors()]
        return error_response(LedgerError("invalid_request"), detail)

    @app.exception_handler(HTTPException)
    async def http_error(_: Request, exc: HTTPException) -> JSONResponse:
        if exc.status_code == 404:
            return error_response(LedgerError("not_found"))
        return JSONResponse(
            {"error": {"code": "http_error", "message": str(exc.detail)}}, exc.status_code
        )

    @app.exception_handler(DBAPIError)
    @app.exception_handler(PoolTimeout)
    async def database(_: Request, exc: Exception) -> JSONResponse:
        lost = isinstance(exc, PoolTimeout) or getattr(exc, "connection_invalidated", False)
        state = getattr(getattr(exc, "orig", None), "sqlstate", None)
        busy = lost or state is None or state[:2] in {"57", "55", "53", "08", "25"}
        return error_response(LedgerError("temporarily_unavailable" if busy else "internal_error"))
