from contextlib import asynccontextmanager
from fastapi import Depends, FastAPI, Header, HTTPException
from sqlalchemy import func, select
from sqlalchemy.orm import Session
from .db import Base, engine, get_db
from .models import Account, Transfer, LedgerEntry, BankEvent
from .schemas import AccountCreate, AccountRead, TransferCreate, TransferRead, BankEventCreate
from .service import post_transfer

@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(engine)  # local demo only; use Alembic in production
    yield

app = FastAPI(title="LedgerFlow", version="0.1.0", lifespan=lifespan)

@app.get("/health")
def health():
    return {"status": "ok"}

@app.post("/accounts", response_model=AccountRead, status_code=201)
def create_account(payload: AccountCreate, db: Session = Depends(get_db)):
    # Demo seed only: opening balances represent pre-existing external funds.
    with db.begin():
        a = Account(owner=payload.owner, balance_cents=payload.opening_balance_cents, currency="USD")
        db.add(a)
        db.flush()
    return a

@app.get("/accounts/{account_id}", response_model=AccountRead)
def get_account(account_id: str, db: Session = Depends(get_db)):
    a = db.get(Account, account_id)
    if not a:
        raise HTTPException(404, "Account not found")
    return a

@app.post("/transfers", response_model=TransferRead, status_code=201)
def create_transfer(payload: TransferCreate, idempotency_key: str = Header(..., alias="Idempotency-Key"), db: Session = Depends(get_db)):
    return post_transfer(db, payload, idempotency_key)

@app.get("/transfers/{transfer_id}", response_model=TransferRead)
def get_transfer(transfer_id: str, db: Session = Depends(get_db)):
    t = db.get(Transfer, transfer_id)
    if not t:
        raise HTTPException(404, "Transfer not found")
    return t

@app.post("/bank/events", status_code=201)
def ingest_bank_event(payload: BankEventCreate, db: Session = Depends(get_db)):
    if payload.status not in {"settled", "failed"}:
        raise HTTPException(422, "status must be settled or failed")
    with db.begin():
        if db.get(BankEvent, payload.event_id):
            raise HTTPException(409, "Event already ingested")
        db.add(BankEvent(**payload.model_dump()))
    return {"status": "received"}

@app.get("/reconciliation")
def reconcile(db: Session = Depends(get_db)):
    # Diagnostic-only comparison. A real platform must model settlement states,
    # pending items, reversals, and signed external bank events.
    transfers = db.scalars(select(Transfer)).all()
    bank_events = db.scalars(select(BankEvent)).all()
    by_transfer = {}
    for event in bank_events:
        by_transfer.setdefault(event.transfer_id, []).append(event)
    mismatches = []
    for t in transfers:
        events = by_transfer.get(t.id, [])
        if not events:
            mismatches.append({"transfer_id": t.id, "reason": "missing_bank_event"})
        elif len(events) != 1 or events[0].amount_cents != t.amount_cents or events[0].status != "settled":
            mismatches.append({"transfer_id": t.id, "reason": "settlement_mismatch"})
    for bank_id in by_transfer.keys() - {t.id for t in transfers}:
        mismatches.append({"transfer_id": bank_id, "reason": "unknown_transfer"})
    bad_entries = db.execute(select(LedgerEntry.transfer_id, func.count(LedgerEntry.id), func.sum(LedgerEntry.amount_cents))
                             .group_by(LedgerEntry.transfer_id)
                             .having((func.count(LedgerEntry.id) != 2) | (func.sum(LedgerEntry.amount_cents) != 0))).all()
    return {"checked_transfers": len(transfers), "mismatches": mismatches,
            "unbalanced_transfers": [x[0] for x in bad_entries],
            "ok": not mismatches and not bad_entries}
