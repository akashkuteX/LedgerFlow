from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from .models import Account, Transfer, LedgerEntry
from .schemas import TransferCreate


def transfer_fingerprint_matches(t: Transfer, req: TransferCreate) -> bool:
    return (t.source_id == req.source_id and t.destination_id == req.destination_id
            and t.amount_cents == req.amount_cents and t.currency == "USD")


def post_transfer(db: Session, req: TransferCreate, key: str) -> Transfer:
    if req.source_id == req.destination_id:
        raise HTTPException(422, "Source and destination must differ")
    if not key or len(key) > 128:
        raise HTTPException(422, "Invalid Idempotency-Key")

    # A DB uniqueness constraint serializes competing identical keys. Commit is
    # atomic: the transfer row, both balance updates and both entries all persist or none do.
    try:
        with db.begin():
            existing = db.scalar(select(Transfer).where(Transfer.idempotency_key == key))
            if existing:
                if not transfer_fingerprint_matches(existing, req):
                    raise HTTPException(409, "Idempotency key reused with different payload")
                return existing

            # Insert FIRST so concurrent identical requests block on the unique index.
            t = Transfer(idempotency_key=key, source_id=req.source_id,
                         destination_id=req.destination_id, amount_cents=req.amount_cents, currency="USD")
            db.add(t)
            db.flush()

            # Stable lock acquisition ordering prevents transfer-direction deadlocks.
            rows = db.scalars(select(Account).where(Account.id.in_([req.source_id, req.destination_id]))
                              .order_by(Account.id).with_for_update()).all()
            accounts = {a.id: a for a in rows}
            if len(accounts) != 2:
                raise HTTPException(404, "Account not found")
            src, dst = accounts[req.source_id], accounts[req.destination_id]
            if src.currency != dst.currency or src.currency != "USD":
                raise HTTPException(422, "Currency mismatch")
            if src.balance_cents < req.amount_cents:
                raise HTTPException(422, "Insufficient funds")
            src.balance_cents -= req.amount_cents
            dst.balance_cents += req.amount_cents
            db.add_all([
                LedgerEntry(transfer_id=t.id, account_id=src.id, amount_cents=-req.amount_cents),
                LedgerEntry(transfer_id=t.id, account_id=dst.id, amount_cents=req.amount_cents),
            ])
        return t
    except IntegrityError:
        db.rollback()
        # Another request won the same idempotency key. Read its committed result.
        winner = db.scalar(select(Transfer).where(Transfer.idempotency_key == key))
        if winner:
            if not transfer_fingerprint_matches(winner, req):
                raise HTTPException(409, "Idempotency key reused with different payload")
            return winner
        raise
