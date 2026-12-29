# Correctness

What LedgerFlow guarantees, what enforces it, and how it is tested. Tests are named by file under
`tests/`.

## Rules and what enforces them

| Rule | Enforced by |
|---|---|
| A posting has exactly two entries, opposite and equal, on the expected accounts | Deferred constraint trigger `check_posting`, at `COMMIT` |
| History never changes | `append_only` triggers reject `UPDATE`, `DELETE` and `TRUNCATE`; a late entry fails `check_posting` |
| A cached balance equals the sum of its entries | Accounts open at zero, and only the `apply_entry` trigger can move `balance_minor` |
| A customer balance is never negative | Row lock and check in `post_ledger`, `CHECK` constraint behind it |
| One key has one outcome | Primary key `(scope, key)`; outcome is final once set; `pending` cannot commit |
| Every posting came from exactly one key | `check_posting` requires the matching `idempotency_requests` row |

The API connects as `ledger_app`. That role owns no tables and cannot insert into, update or delete
from the journal, transfers, keys or balances. Its only way to move money is to call the
`post_ledger` function, and the constraints and triggers above also check what that function
writes.

**What this does not stop.** The table owner or a superuser can disable triggers or drop
constraints. The SQL audit exists to detect that afterwards.

## Sign convention

`journal_entries.amount_minor` is the signed change to that account's balance. The source gets
the negative entry and the destination the positive one. Customer balances are money owed to
customers (a liability), so in bookkeeping terms a negative entry is a debit and a positive entry
is a credit. The offset account goes negative when customers are funded, so all balances
together always add up to zero.

## Locks

Every posting is one call to `post_ledger`, which is one `READ COMMITTED` transaction. It takes locks
in one order:

1. The idempotency key, by inserting its row. A second request with the same key waits here.
2. All accounts involved, in one `SELECT ... ORDER BY id FOR UPDATE`.

A transaction waiting for a key holds no other lock, and account locks are always taken in
ascending order, so these waits cannot form a cycle.

**Why v1 deadlocked although it sorted its locks.** v1 inserted the `transfers` row first. Its
foreign keys took `FOR KEY SHARE` on both accounts. Two transfers from the same account each held
that shared lock, then each asked for `FOR UPDATE` and waited for the other. v2 inserts nothing
that references `accounts` until it holds the account locks, and `idempotency_requests`
deliberately has no foreign key to `accounts`. Regression test:
`concurrency/test_races.py::test_v1_deadlock_case_is_fixed`.

This covers the transactions in this codebase, not any future one. Real deadlocks are still
retried and counted in `ledgerflow_db_retries_total`.

## Idempotency

* The key is scoped to the caller. Two clients can use the same key without seeing each other.
* The fingerprint is a versioned SHA-256 of scope, operation, accounts, amount and currency.
* The outcome commits in the same transaction as the money. There is no separate "in progress"
  record to clean up.
* Business rejections (`insufficient_funds`, `account_closed` and so on) are stored. Replaying the
  key returns the same rejection even if the account has since been funded.
* Malformed requests, authentication failures and 503s do not use up the key.
* Keys are kept forever in v2.

## Failures

| Failure | Result |
|---|---|
| Deadlock or serialization failure | Whole transaction rerun, up to 5 attempts with jittered backoff |
| Connection lost, including during `COMMIT` | Rerun under the same key. If the first commit did land, the rerun finds it and replays it |
| Lock timeout, statement timeout or pool exhaustion | 503 with `Retry-After`; retry with the same key |
| Process killed before commit | PostgreSQL rolls back everything, including the key |
| Response lost after commit | Retry returns the original posting |

A 201 is sent only after `COMMIT` returns.

## Reconciliation

The worker compares transfers with settlement events from a **simulated** bank feed. The feed is
built from what the client intended to send, not from ledger rows, and the API role can only read
it.

* **When a transfer is due.** A run fixes a cutoff when it is requested. Transfers posted after
  `cutoff - grace` count as not yet due and are never reported missing. The grace period also has
  to exceed the longest posting transaction (10 s statement timeout), because `posted_at` is set
  just before commit.
* **Which events count.** Voided events and events corrected by a later one are ignored. A pending
  event gives way to a settled or failed one. All events ingested before the run are considered.
* **Snapshot.** Findings, resolutions and the run's completion are written in one
  `REPEATABLE READ` transaction, so the counts in a run agree with each other.
* **Eventually consistent.** The ledger is never waiting for the bank. A discrepancy appears, and
  clears, at the next run after the relevant event is ingested.
* **Issues.** One open issue per type and reference. Repeating a run changes nothing. A fixed
  problem is marked resolved; if it returns, a new row is opened and the old one stays.
* **Crashes.** An advisory lock allows one active worker and is released by PostgreSQL if the
  worker dies. Each feed page commits together with the cursor. An interrupted run is picked up
  again with its original cutoff, up to 3 attempts.

Reconciliation only reports. It never edits the journal.
