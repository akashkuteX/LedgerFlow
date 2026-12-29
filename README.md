# LedgerFlow — Transaction-Safe Ledger Service

A **portfolio/demo** payments backend targeted at financial-platform engineering interviews.
**Not production banking software. No real money or real bank connections.**

## Included

- Python / FastAPI + PostgreSQL; balances stored as integer cents
- Atomic double-entry transfers (two equal/opposite journal entries in one SQL transaction)
- `SELECT ... FOR UPDATE` row-level locking in deterministic account-ID order
- Unique idempotency key per transfer; duplicate requests return the original transfer, conflicting payload returns 409
- Test-only/demo account opening balances; mock bank-settlement events and reconciliation report
- Postgres integration tests, concurrency replay test, Locust load-test scaffold, Docker Compose, GitHub Actions

## Quick start

```bash
docker compose up --build -d
curl http://localhost:8000/health
```

Explore: http://localhost:8000/docs

Create two accounts:

```bash
curl -s -X POST http://localhost:8000/accounts -H 'Content-Type: application/json' \
 -d '{"owner":"Alice","opening_balance_cents":100000}'
curl -s -X POST http://localhost:8000/accounts -H 'Content-Type: application/json' \
 -d '{"owner":"Bob","opening_balance_cents":0}'
```

Copy the returned account IDs:

```bash
curl -X POST http://localhost:8000/transfers \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-transfer-001' \
  -d '{"source_id":"<ALICE_ID>","destination_id":"<BOB_ID>","amount_cents":2500}'
```

Send the same request with the same idempotency key again: it returns the original transfer instead of charging twice. Changing the payload with the same key produces HTTP 409.

Create a bank settlement event using the returned transfer ID, then inspect `GET /reconciliation`:

```bash
curl -X POST http://localhost:8000/bank/events -H 'Content-Type: application/json' \
 -d '{"event_id":"mock-event-1","transfer_id":"<TRANSFER_ID>","amount_cents":2500,"status":"settled"}'
curl http://localhost:8000/reconciliation
```

## Integration tests

**WARNING: tests drop all tables in the configured database. Never point tests at a populated database.**

Create separate test database:

```bash
docker compose exec db psql -U ledger -d ledgerflow -c 'CREATE DATABASE ledgerflow_test;'
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
DATABASE_URL='postgresql+psycopg://ledger:ledger@localhost:5432/ledgerflow_test' \
 LEDGERFLOW_TEST_DB=1 pytest -q --cov=app
```

## Load testing

```bash
pip install -r requirements.txt
python scripts/seed.py  # copy the two account IDs
SOURCE_ACCOUNT_ID='...' DEST_ACCOUNT_ID='...' \
 locust -f loadtests/locustfile.py --host http://localhost:8000
```

Open http://localhost:8089 and configure users / spawn rate. Run under a defined CPU/RAM/database setup and report *measured* throughput, p95 latency, error count, and consistency checks. The provided seed source account has finite funds; tests exhausting them yield expected 422 responses. For extended runs, adjust the fixture or alternate account directions.

## Key correctness properties

1. No half-posted transfers: balances, transfer record, and two entries share one DB transaction.
2. Per-transfer sum of entries is zero; both entries have the same amount with opposite sign.
3. SQL locks protect concurrent debits; ordered locks minimize deadlocks.
4. Unique idempotency keys guard against duplicate transfer posting.
5. Insufficient funds raises 422; no transfer record or ledger entries commit.

## Engineering limitations / next steps

- Opening balances are **demo fixtures**, not journaled funding events. For a fully auditable ledger, use a system clearing account and journal every balance change (including initial funding).
- Account balance is a denormalized operational projection of journal entries; add continuous balance-vs-journal invariant checks, opening entries, and tamper controls.
- Reconciliation is synchronous, not a scheduled job. Add a CLI/background worker, pagination, reconciliation cutoffs, settlement statuses, reversals, and alerting.
- No authentication, RBAC, rate limiting, transfer limits, immutable audit logging, external bank signatures, or secrets management. Do not expose publicly.
- Tests exercise concurrency. Add process-kill fault injection with network proxy and assert all-or-nothing after DB restart.
- Add Alembic migrations, structured logging, Prometheus metrics, tracing, indexed queries and a repeatable benchmark harness.

## Proposed resume milestones (not measured yet)

- 10,000 idempotency replays, **zero** duplicate postings
- >=500 successful transfers/sec, <200ms p95 (benchmark aspirational; depends on infrastructure)
- 10,000 mock settlements with reconciliation report identifying all injected discrepancies
- Crash/retry fault tests showing no lost or duplicated funds

**Never claim these as achieved before testing.**
