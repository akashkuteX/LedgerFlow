# Progress log

Each phase lists what was run and what actually came back. Commit SHAs are in `git log`;
phases map to commits by subject line.

## Phase 0: inspect

**Inventory.** v1 was a 5-file FastAPI app (`app/`), 5 tests, a Locust stub, Compose and one CI
workflow. It was not under version control, and the GitHub repository was empty, so there was no
history to preserve. v1 is imported unchanged as the first commit. No benchmark artifacts existed.

**Baseline.** v1 suite on PostgreSQL 16.15: `5 passed`, 89% line coverage.

**Historical deadlock, reproduced.** 100 rounds of two concurrent transfers ($400 and $300 from a
$500 account) against unmodified v1 code gave 97 `DeadlockDetected` errors out of 200 requests.
Cause: v1 inserted the `transfers` row first. Its account foreign keys take `FOR KEY SHARE` locks,
so both transactions held a share lock before each asked for `FOR UPDATE`. Ordering the
`FOR UPDATE` by account ID could not help, because the cycle was a lock upgrade on one row.

**v1 gaps addressed by v2.** Opening balances bypassed the journal; no authentication; tables made
by `create_all`; the journal was mutable; reconciliation loaded every row into memory.

**Environment.** Windows 11, i7-10750H (6 cores, 12 threads), 16 GB RAM, Docker with 12 CPUs and
7.7 GiB. Another project's containers run on this machine and are left alone.

## Phase 1: foundation

Pinned and locked dependencies, settings, Compose with separate owner and runtime roles, Alembic,
health endpoints, per-test databases, CI definition.

Verified: `10 passed`; ruff and mypy clean; `docker compose up --wait api` reports ready.

## Phase 2: accounting

Schema `0002`, posting service, SQL audit. Balances have no direct write path: an insert into
`journal_entries` moves them through a trigger, and the app role has no privilege on the column.
Every posting is re-checked at commit by a deferred constraint trigger.

Verified: `35 passed`, including 19 invalid postings tried as both the app role and the table
owner, 15 attempts to rewrite history, one negative control for each of the 13 audit checks, and
60 random operation sequences compared with an in-memory model. The full audit runs after every
database test.

## Phase 3: concurrency, idempotency, API

Verified: `69 passed`; ruff and mypy clean. Branch-aware coverage: `services/posting.py` 95%,
`repositories/ledger.py` and `domain/` 100%.

* v1's deadlock case: 100 rounds, one success and one `insufficient_funds` each, 0 deadlocks.
* 200 opposite-direction transfers in 25 batches of 8 parallel: 0 deadlocks, exact balances.
* A deliberately provoked real deadlock (outside session, wrong lock order) is retried and posts once.

## Phase 4: reconciliation

Verified: `12 passed` in `tests/reconciliation`.

* Acceptance fixture: 1,000 due transfers with 20 missing, 10 wrong amounts, 5 unknown references
  and 5 conflicting duplicates, plus 20 not yet due and 50 identical repeats. Found 40 of 40, with
  0 false positives. Repeating the run and resending the feed opened nothing new. After
  corrections all 40 resolved and 1,020 of 1,020 matched.
* A real worker process was killed at each of 5 points; a new worker finished with exact results.

## Phase 5: fault injection

Verified: run `20261229T144225Z-faults`, clean tree at `9e6950c`, 240 of 240 trials injected and
passed, audit clean.

| Fault | Trials | Result |
|---|---:|---|
| API process killed before commit (4 points, 25 each) | 100 | nothing persisted; retry posted once |
| API process killed after commit, before the response | 100 | retry returned the original transfer ID |
| PostgreSQL session terminated mid-transaction | 40 | API recovered by itself; posted once |

The same run also covers a retry storm (60 keys, 600 clients, short timeouts: 60 postings) and
`SIGKILL` of PostgreSQL under load (no acknowledged transfer lost, none posted twice).

Two earlier full runs are kept as `*-faults-harness-race`. They ended with 3 and 2 trials that
never reached injection, because the harness read a marker file too early (then hit a Windows file
lock). No ledger check failed in either. Both causes are fixed.
