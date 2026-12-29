from concurrent.futures import ThreadPoolExecutor
from sqlalchemy import func, select
from app.db import SessionLocal
from app.models import LedgerEntry, Transfer


def test_atomic_balanced_transfer(client, pair):
    a, b = pair
    payload = {"source_id": a["id"], "destination_id": b["id"], "amount_cents": 1250}
    r = client.post("/transfers", json=payload, headers={"Idempotency-Key": "test-1"})
    assert r.status_code == 201, r.text
    assert client.get(f'/accounts/{a["id"]}').json()["balance_cents"] == 98750
    assert client.get(f'/accounts/{b["id"]}').json()["balance_cents"] == 1250
    with SessionLocal() as db:
        entries = db.scalars(select(LedgerEntry).where(LedgerEntry.transfer_id == r.json()["id"])).all()
        assert len(entries) == 2
        assert sum(e.amount_cents for e in entries) == 0


def test_replay_and_conflicting_key(client, pair):
    a, b = pair
    p = {"source_id": a["id"], "destination_id": b["id"], "amount_cents": 500}
    headers = {"Idempotency-Key": "same-request"}
    first = client.post("/transfers", json=p, headers=headers)
    second = client.post("/transfers", json=p, headers=headers)
    assert first.status_code == second.status_code == 201
    assert first.json()["id"] == second.json()["id"]
    assert client.post("/transfers", json={**p, "amount_cents": 600}, headers=headers).status_code == 409
    with SessionLocal() as db:
        assert db.scalar(select(func.count()).select_from(Transfer)) == 1


def test_insufficient_funds_does_not_write(client, pair):
    a, b = pair
    p = {"source_id": a["id"], "destination_id": b["id"], "amount_cents": 100001}
    assert client.post("/transfers", json=p, headers={"Idempotency-Key": "no-funds"}).status_code == 422
    with SessionLocal() as db:
        assert db.scalar(select(func.count()).select_from(Transfer)) == 0


def test_concurrent_same_key_one_transfer(client, pair):
    a, b = pair
    p = {"source_id": a["id"], "destination_id": b["id"], "amount_cents": 200}
    def send(_):
        return client.post("/transfers", json=p, headers={"Idempotency-Key": "storm"})
    with ThreadPoolExecutor(max_workers=8) as pool:
        responses = list(pool.map(send, range(32)))
    assert all(r.status_code == 201 for r in responses), [(r.status_code, r.text) for r in responses]
    assert len({r.json()["id"] for r in responses}) == 1
    assert client.get(f'/accounts/{a["id"]}').json()["balance_cents"] == 99800


def test_reconciliation(client, pair):
    a, b = pair
    p = {"source_id": a["id"], "destination_id": b["id"], "amount_cents": 100}
    t = client.post("/transfers", json=p, headers={"Idempotency-Key": "bank-test"}).json()
    assert client.get("/reconciliation").json()["ok"] is False
    assert client.post("/bank/events", json={"event_id": "evt1", "transfer_id": t["id"], "amount_cents": 100, "status": "settled"}).status_code == 201
    report = client.get("/reconciliation").json()
    assert report["ok"] is True
    assert report["unbalanced_transfers"] == []
