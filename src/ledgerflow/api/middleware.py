"""Outermost layer: request ID, body limit, timing, one log line, and a last-resort 500."""

from __future__ import annotations

import logging
import re
import time
from uuid import uuid4

from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from ledgerflow.api.errors import error_response
from ledgerflow.domain.errors import LedgerError
from ledgerflow.observability import metrics
from ledgerflow.observability.logs import log, logger

MAX_BODY_BYTES = 16 * 1024
_REQUEST_ID = re.compile(r"[A-Za-z0-9._-]{1,64}")


class RequestMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        headers = Headers(scope=scope)
        supplied = headers.get("x-request-id", "")
        request_id = supplied if _REQUEST_ID.fullmatch(supplied) else uuid4().hex
        started = time.perf_counter()
        status = 0

        async def send_with_id(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                MutableHeaders(scope=message)["X-Request-ID"] = request_id
            await send(message)

        try:
            if self._too_large(headers):
                too_large = error_response(LedgerError("payload_too_large"))
                await too_large(scope, receive, send_with_id)
            else:
                await self.app(scope, receive, send_with_id)
        except Exception:
            logger.exception("unhandled_error", extra={"fields": {"request_id": request_id}})
            if status:
                raise
            failed = error_response(LedgerError("internal_error"))
            await failed(scope, receive, send_with_id)

        elapsed = time.perf_counter() - started
        route = getattr(scope.get("route"), "path", "unmatched")
        metrics.HTTP_SECONDS.labels(scope["method"], route, str(status)).observe(elapsed)
        if not route.startswith(("/health", "/metrics")):
            log(
                "request",
                logging.ERROR if status >= 500 else logging.INFO,
                request_id=request_id,
                method=scope["method"],
                route=route,
                status=status,
                duration_ms=round(elapsed * 1000, 2),
            )

    @staticmethod
    def _too_large(headers: Headers) -> bool:
        if "transfer-encoding" in headers:  # size unknown up front; no client needs it here
            return True
        length = headers.get("content-length", "0")
        return not length.isdigit() or int(length) > MAX_BODY_BYTES
