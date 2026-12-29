"""Health and metrics. Liveness has no dependencies; readiness proves the database is usable."""

from __future__ import annotations

from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from ledgerflow.api.auth import Admin
from ledgerflow.observability import metrics

router = APIRouter(tags=["operations"])


@router.get("/health/live")
async def live() -> dict[str, str]:
    # On the event loop, so a full thread pool cannot make a healthy process look dead.
    return {"status": "alive"}


@router.get("/health/ready")
def ready(request: Request) -> JSONResponse:
    try:
        with request.app.state.engine.connect() as conn:
            conn.execute(text("SELECT 1 FROM accounts LIMIT 1"))
    except SQLAlchemyError:
        return JSONResponse({"status": "unavailable"}, status_code=503)
    return JSONResponse({"status": "ready"})


@router.get("/metrics", response_class=Response)
def get_metrics(_: Admin) -> Response:
    """Prometheus text format. Needs an admin key."""
    return Response(metrics.render(), media_type="text/plain; version=0.0.4")
