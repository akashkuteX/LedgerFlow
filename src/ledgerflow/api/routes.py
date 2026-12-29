"""HTTP endpoints. Handlers are plain functions, so FastAPI runs their blocking database
calls in its thread pool and never on the event loop."""

from __future__ import annotations

from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, Header, Query, Request, Response
from sqlalchemy import Engine

from ledgerflow.api.auth import Admin, Caller
from ledgerflow.api.schemas import (
    AccountCreate,
    AccountRead,
    EntryPage,
    EntryRead,
    ErrorRead,
    FundingCreate,
    IssuePage,
    IssueRead,
    PostingRead,
    RunCreate,
    RunRead,
    TransferCreate,
)
from ledgerflow.domain.errors import LedgerError
from ledgerflow.domain.models import SYSTEM_ACCOUNT_ID, Account, Command, Principal
from ledgerflow.faults import hook_from_header
from ledgerflow.observability import metrics
from ledgerflow.repositories import ledger
from ledgerflow.services import reconciliation


def errors(*codes: int) -> dict[int | str, dict[str, Any]]:
    return {code: {"model": ErrorRead} for code in codes}


IdempotencyKey = Annotated[
    str,
    Header(
        alias="Idempotency-Key",
        min_length=1,
        max_length=128,
        pattern=r"^[\x21-\x7e]+$",
        description="Unique per intended posting. Reuse the same key when retrying.",
    ),
]
Failpoint = Annotated[str | None, Header(alias="X-Failpoint", include_in_schema=False)]

router = APIRouter(prefix="/v1", tags=["ledger"], responses=errors(401, 422, 503))
admin = APIRouter(prefix="/v1", tags=["admin"], responses=errors(401, 403, 422, 503))


def _post(
    request: Request, caller: Principal, key: str, command: Command, failpoint: str | None = None
) -> Response:
    hook = hook_from_header(request.app.state.settings, failpoint)
    outcome = "error"
    try:
        result = request.app.state.posting.execute(caller, key, command, hook)
        outcome = "replayed" if result.replayed else "committed"
    except LedgerError as exc:
        outcome = {409: "conflict", 503: "unavailable"}.get(exc.status, "rejected")
        raise
    finally:
        metrics.POSTINGS.labels(command.operation, outcome).inc()
    hook("after_commit")
    # Already typed and complete, so skip FastAPI's second round of validation.
    return Response(
        PostingRead.of(result.posting).model_dump_json(),
        status_code=201,
        media_type="application/json",
        headers={"Idempotent-Replay": "true"} if result.replayed else None,
    )


def _visible_account(engine: Engine, caller: Principal, account_id: UUID) -> Account:
    with engine.connect() as conn:
        account = ledger.find_account(conn, account_id)
    if account is None or not (caller.is_admin or account.owner_scope == caller.scope):
        raise LedgerError("not_found")  # same answer either way, so IDs cannot be probed
    return account


@router.post("/transfers", status_code=201, response_model=PostingRead, responses=errors(404, 409))
def create_transfer(
    body: TransferCreate,
    key: IdempotencyKey,
    caller: Caller,
    request: Request,
    x_failpoint: Failpoint = None,
) -> Response:
    """Move money between two accounts, exactly once per key.

    A replay returns the original body and status with `Idempotent-Replay: true`. The same key
    with a different request is a 409. Business rejections are stored too, so replaying a
    rejected key returns the same rejection; use a new key for a new attempt.
    """
    command = Command(
        "transfer",
        body.source_account_id,
        body.destination_account_id,
        body.amount_minor,
        body.currency,
    )
    return _post(request, caller, key, command, x_failpoint)


@router.get("/transfers/{transfer_id}", responses=errors(404))
def get_transfer(transfer_id: UUID, caller: Caller, request: Request) -> PostingRead:
    """Visible to the owners of either account, and to admins."""
    with request.app.state.engine.connect() as conn:
        posting = ledger.find_transfer(conn, transfer_id)
        if posting is None:
            raise LedgerError("not_found")
        if not caller.is_admin:
            sides = (posting.source_account_id, posting.destination_account_id)
            found = (ledger.find_account(conn, side) for side in sides)
            if caller.scope not in {a.owner_scope for a in found if a}:
                raise LedgerError("not_found")
    return PostingRead.of(posting)


@router.get("/accounts/{account_id}", responses=errors(404))
def get_account(account_id: UUID, caller: Caller, request: Request) -> AccountRead:
    return AccountRead.of(_visible_account(request.app.state.engine, caller, account_id))


@router.get("/accounts/{account_id}/entries", responses=errors(404))
def get_entries(
    account_id: UUID,
    caller: Caller,
    request: Request,
    cursor: Annotated[str | None, Query(pattern=r"^[1-9][0-9]{0,17}$")] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> EntryPage:
    """Newest first. Entries posted while you page appear only on a fresh first page."""
    _visible_account(request.app.state.engine, caller, account_id)
    with request.app.state.engine.connect() as conn:
        rows = ledger.list_entries(conn, account_id, int(cursor) if cursor else None, limit + 1)
    page = [EntryRead.model_validate(dict(r._mapping)) for r in rows[:limit]]
    return EntryPage(entries=page, next_cursor=str(page[-1].id) if len(rows) > limit else None)


@admin.post("/accounts", status_code=201)
def create_account(body: AccountCreate, _: Admin, request: Request) -> AccountRead:
    """Open an account with a zero balance. Not idempotent: each call opens a new account."""
    with request.app.state.engine.begin() as conn:
        account = ledger.insert_account(conn, body.owner_scope)
    return AccountRead.of(account)


@admin.post(
    "/admin/funding", status_code=201, response_model=PostingRead, responses=errors(404, 409)
)
def fund_account(
    body: FundingCreate, key: IdempotencyKey, caller: Admin, request: Request
) -> Response:
    """Credit an account from the controlled offset account, as a balanced journal posting."""
    command = Command(
        "funding", SYSTEM_ACCOUNT_ID, body.account_id, body.amount_minor, body.currency
    )
    return _post(request, caller, key, command)


@admin.post(
    "/transfers/{transfer_id}/reversal",
    status_code=201,
    response_model=PostingRead,
    responses=errors(404, 409),
)
def reverse_transfer(
    transfer_id: UUID, key: IdempotencyKey, caller: Admin, request: Request
) -> Response:
    """Undo a transfer with a new opposite posting. The original is never changed."""
    command = Command("reversal", reverses=transfer_id)
    return _post(request, caller, key, command)


def _run(engine: Engine, run_id: UUID) -> RunRead:
    with engine.connect() as conn:
        row = reconciliation.get_run(conn, run_id)
    if row is None:
        raise LedgerError("not_found")
    return RunRead.model_validate(dict(row._mapping))


@admin.post("/admin/reconciliation/runs", status_code=202)
def start_run(body: RunCreate, _: Admin, request: Request) -> RunRead:
    """Queue a run for the reconciliation worker and return at once."""
    state = request.app.state
    grace = body.grace_seconds
    with state.engine.begin() as conn:
        run_id = reconciliation.request_run(
            conn, "manual", state.settings.settlement_grace_s if grace is None else grace
        )
    return _run(state.engine, run_id)


@admin.get("/admin/reconciliation/runs/{run_id}", responses=errors(404))
def get_run(run_id: UUID, _: Admin, request: Request) -> RunRead:
    return _run(request.app.state.engine, run_id)


@admin.get("/admin/reconciliation/issues")
def get_issues(
    _: Admin,
    request: Request,
    status: Literal["open", "resolved"] | None = None,
    cursor: Annotated[str, Query(pattern=r"^[0-9]{1,18}$")] = "0",
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> IssuePage:
    """Oldest first. Resolved issues are kept."""
    with request.app.state.engine.connect() as conn:
        rows = reconciliation.list_issues(conn, status, int(cursor), limit + 1)
    page = [IssueRead.model_validate(dict(r._mapping)) for r in rows[:limit]]
    return IssuePage(issues=page, next_cursor=str(page[-1].id) if len(rows) > limit else None)
