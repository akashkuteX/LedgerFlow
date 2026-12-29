"""Compare settled bank events with posted transfers. Never touches the journal.

One worker at a time holds a session-level advisory lock, which PostgreSQL releases if the
worker dies. Each step is safe to repeat after a crash:

* A feed page and the cursor move in one transaction, so a page is ingested once.
* A run fixes its cutoff when requested. Findings, resolutions and completion commit together.
"""

from __future__ import annotations

import json
import time
from collections.abc import Sequence
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import Connection, Engine, Row, text

from ledgerflow.observability import metrics
from ledgerflow.observability.logs import log
from ledgerflow.services.posting import Hook, no_hook

LOCK_ID = 0x1ED6E2
MAX_RUN_ATTEMPTS = 3

_FETCH = text("""
    SELECT seq, external_event_id, external_transfer_reference, currency, amount_minor, status,
           occurred_at, corrects_event_id
    FROM mockbank.events WHERE seq > :after ORDER BY seq LIMIT :limit""")
_FIELDS = (
    "external_event_id",
    "external_transfer_reference",
    "currency",
    "amount_minor",
    "status",
    "occurred_at",
    "corrects_event_id",
)
_INGEST = text(f"""
    INSERT INTO settlement_events ({", ".join(_FIELDS)})
    VALUES ({", ".join(":" + f for f in _FIELDS)}) ON CONFLICT DO NOTHING""")
# A repeat that says the same thing is ignored; one that disagrees is kept as evidence.
_INGEST_CONFLICT = text("""
    INSERT INTO settlement_event_conflicts (external_event_id, payload)
    SELECT external_event_id, CAST(:payload AS jsonb) FROM settlement_events
    WHERE external_event_id = :external_event_id
      AND (external_transfer_reference, currency, amount_minor, status, corrects_event_id)
          IS DISTINCT FROM (:external_transfer_reference, :currency, CAST(:amount_minor AS bigint),
                            :status, CAST(:corrects_event_id AS text))
    ON CONFLICT DO NOTHING""")

# An event counts unless it was voided or a later event corrects it. A pending event is
# superseded by any settled or failed one for the same reference.
_FINDINGS = """
    WITH effective AS (
        SELECT * FROM settlement_events e
        WHERE e.status <> 'voided' AND NOT EXISTS (
            SELECT 1 FROM settlement_events c WHERE c.corrects_event_id = e.external_event_id)
    ), by_reference AS (
        SELECT external_transfer_reference AS reference,
               count(*) FILTER (WHERE status <> 'pending') AS decided,
               count(DISTINCT (amount_minor, currency, status))
                   FILTER (WHERE status <> 'pending') AS versions,
               min(amount_minor) FILTER (WHERE status <> 'pending') AS amount_minor,
               min(currency) FILTER (WHERE status <> 'pending') AS currency,
               min(status) FILTER (WHERE status <> 'pending') AS status,
               (array_agg(external_event_id ORDER BY external_event_id))[1:10] AS event_ids
        FROM effective GROUP BY external_transfer_reference
    ), conflicted AS (
        SELECT e.external_transfer_reference AS reference, jsonb_agg(k.payload) AS payloads
        FROM settlement_event_conflicts k JOIN effective e USING (external_event_id)
        GROUP BY e.external_transfer_reference
    ), compared AS (
        SELECT CASE
                   WHEN k.reference IS NOT NULL OR s.versions > 1 THEN 'conflicting_duplicate'
                   WHEN s.reference IS NULL THEN 'missing_settlement'
                   WHEN s.decided = 0 THEN 'settlement_overdue'
                   WHEN s.currency <> t.currency THEN 'currency_mismatch'
                   WHEN s.amount_minor <> t.amount_minor THEN 'amount_mismatch'
                   WHEN s.status <> 'settled' THEN 'settlement_failed'
               END AS issue_type,
               t.id::text AS reference,
               jsonb_strip_nulls(jsonb_build_object(
                   'ledger_amount_minor', t.amount_minor, 'bank_amount_minor', s.amount_minor,
                   'bank_currency', s.currency, 'bank_status', s.status,
                   'event_ids', s.event_ids, 'conflicting_payloads', k.payloads)) AS evidence
        FROM transfers t
        LEFT JOIN by_reference s ON s.reference = t.id::text
        LEFT JOIN conflicted k ON k.reference = t.id::text
        WHERE t.posted_at <= :horizon
        UNION ALL
        SELECT 'unknown_reference', s.reference,
               jsonb_strip_nulls(jsonb_build_object(
                   'bank_amount_minor', s.amount_minor, 'event_ids', s.event_ids))
        FROM by_reference s
        WHERE NOT EXISTS (SELECT 1 FROM transfers t WHERE t.id::text = s.reference)
    )"""
_RECORD = text(f"""{_FINDINGS}, recorded AS (
        INSERT INTO reconciliation_issues
            (issue_type, reference, evidence, first_run_id, last_run_id)
        SELECT issue_type, reference, evidence, :run, :run FROM compared
        WHERE issue_type IS NOT NULL
        ON CONFLICT (issue_type, reference) WHERE status = 'open'
        DO UPDATE SET evidence = excluded.evidence, last_run_id = excluded.last_run_id
        RETURNING issue_type, first_run_id = :run AS is_new)
    SELECT issue_type, count(*) AS found, count(*) FILTER (WHERE is_new) AS opened
    FROM recorded GROUP BY issue_type ORDER BY issue_type""")
# Resolve only what this run looked at: an older cutoff must not close newer issues.
_RESOLVE = text("""
    UPDATE reconciliation_issues i
    SET status = 'resolved', resolved_run_id = :run, resolved_at = now()
    WHERE i.status = 'open' AND i.last_run_id <> :run
      AND (i.issue_type = 'unknown_reference' OR EXISTS (
          SELECT 1 FROM transfers t WHERE t.id::text = i.reference AND t.posted_at <= :horizon))""")

_RUN = """id, trigger, status, cutoff, grace_seconds, attempts, feed_watermark, summary, error,
          requested_at, started_at, finished_at"""


def request_run(
    conn: Connection, trigger: str, grace_seconds: int, cutoff: datetime | None = None
) -> UUID:
    """Queue a run. Transfers posted after ``cutoff - grace_seconds`` are not yet due."""
    run_id = uuid4()
    sql = text("""
        INSERT INTO reconciliation_runs (id, trigger, grace_seconds, cutoff)
        VALUES (:id, :trigger, :grace, coalesce(CAST(:cutoff AS timestamptz), now()))""")
    conn.execute(sql, {"id": run_id, "trigger": trigger, "grace": grace_seconds, "cutoff": cutoff})
    return run_id


def get_run(conn: Connection, run_id: UUID) -> Row[Any] | None:
    sql = text(f"SELECT {_RUN} FROM reconciliation_runs WHERE id = :id")
    return conn.execute(sql, {"id": run_id}).first()


def list_issues(
    conn: Connection, status: str | None, after_id: int, limit: int
) -> Sequence[Row[Any]]:
    sql = text("""
        SELECT id, issue_type, reference, status, evidence, first_run_id, last_run_id,
               resolved_run_id, opened_at, resolved_at
        FROM reconciliation_issues
        WHERE id > :after AND (CAST(:status AS text) IS NULL OR status = :status)
        ORDER BY id LIMIT :limit""")
    return conn.execute(sql, {"after": after_id, "status": status, "limit": limit}).all()


class Reconciler:
    def __init__(
        self,
        engine: Engine,
        *,
        page_size: int = 500,
        interval_s: float = 60.0,
        grace_seconds: int = 3600,
        hook: Hook = no_hook,
    ) -> None:
        self._engine = engine
        self._page_size = page_size
        self._interval_s = interval_s
        self._grace_seconds = grace_seconds
        self._hook = hook

    def step(self, *, schedule: bool = True) -> list[UUID] | None:
        """Ingest new events and process every open run. None if another worker is active."""
        with self._engine.connect().execution_options(isolation_level="AUTOCOMMIT") as lock:
            if not lock.execute(text("SELECT pg_try_advisory_lock(:id)"), {"id": LOCK_ID}).scalar():
                return None
            try:
                if schedule:
                    self._schedule()
                self.ingest()
                done = []
                while run := self._claim():
                    if self._process(run):
                        done.append(run.id)
                return done
            finally:
                if not lock.invalidated:
                    lock.execute(text("SELECT pg_advisory_unlock(:id)"), {"id": LOCK_ID})

    def ingest(self) -> int:
        """Copy the feed in pages, each committed together with its cursor position."""
        total = 0
        while True:
            with self._engine.connect() as conn:
                after = conn.execute(
                    text("SELECT last_seq FROM feed_cursors WHERE feed = 'mockbank'")
                ).scalar_one()
                # Fetch outside the write transaction, as a real network feed would be.
                page = conn.execute(_FETCH, {"after": after, "limit": self._page_size}).all()
            if not page:
                return total
            self._hook("after_fetch")
            events = [self._event(row) for row in page]
            with self._engine.begin() as conn:
                moved = conn.execute(
                    text("""UPDATE feed_cursors SET last_seq = :last
                            WHERE feed = 'mockbank' AND last_seq = :after"""),
                    {"last": page[-1].seq, "after": after},
                )
                if moved.rowcount != 1:
                    raise RuntimeError("feed cursor moved underneath us")
                conn.execute(_INGEST, events)
                conn.execute(_INGEST_CONFLICT, events)
                self._hook("during_ingest")
            total += len(page)
            metrics.SETTLEMENT_EVENTS.inc(len(page))
            self._hook("after_page")

    @staticmethod
    def _event(row: Row[Any]) -> dict[str, Any]:
        event = {field: getattr(row, field) for field in _FIELDS}
        return event | {"payload": json.dumps(event, default=str, sort_keys=True)}

    def _schedule(self) -> None:
        with self._engine.begin() as conn:
            due = conn.execute(
                text("""SELECT NOT EXISTS (
                            SELECT 1 FROM reconciliation_runs WHERE trigger = 'scheduled'
                            AND requested_at > now() - make_interval(secs => :interval))"""),
                {"interval": self._interval_s},
            ).scalar()
            if due:
                request_run(conn, "scheduled", self._grace_seconds)

    def _claim(self) -> Row[Any] | None:
        """Take the oldest open run. One already 'running' was left by a worker that died."""
        with self._engine.begin() as conn:
            return conn.execute(
                text(f"""
                    UPDATE reconciliation_runs
                    SET status = 'running', attempts = attempts + 1, started_at = now()
                    WHERE id = (SELECT id FROM reconciliation_runs
                                WHERE status IN ('queued', 'running')
                                ORDER BY requested_at, id LIMIT 1)
                    RETURNING {_RUN}, cutoff - make_interval(secs => grace_seconds) AS horizon""")
            ).first()

    def _process(self, run: Row[Any]) -> bool:
        started = time.perf_counter()
        self._hook("after_claim")
        try:
            summary = self._compare(run)
        except Exception as exc:
            final = run.attempts >= MAX_RUN_ATTEMPTS
            with self._engine.begin() as conn:
                conn.execute(
                    text("""UPDATE reconciliation_runs SET status = :status, error = :error,
                                finished_at = CASE WHEN :final THEN now() END
                            WHERE id = :id AND status = 'running'"""),
                    {
                        "id": run.id,
                        "status": "failed" if final else "queued",
                        "final": final,
                        "error": type(exc).__name__,
                    },
                )
            metrics.RECONCILIATION_RUNS.labels("failed" if final else "retried").inc()
            log("reconciliation_failed", 40, run_id=run.id, error=type(exc).__name__, final=final)
            return False
        elapsed = time.perf_counter() - started
        metrics.RECONCILIATION_RUNS.labels("completed").inc()
        metrics.RECONCILIATION_SECONDS.observe(elapsed)
        for issue_type, count in summary["opened"].items():
            metrics.RECONCILIATION_ISSUES.labels(issue_type).inc(count)
        log("reconciliation_completed", run_id=run.id, seconds=round(elapsed, 3), **summary)
        return True

    def _compare(self, run: Row[Any]) -> dict[str, Any]:
        """Compare and record in one REPEATABLE READ snapshot, so counts agree."""
        params = {"run": run.id, "horizon": run.horizon}
        connection = self._engine.connect().execution_options(isolation_level="REPEATABLE READ")
        with connection as conn, conn.begin():
            conn.execute(text("SET LOCAL statement_timeout = '120s'"))
            watermark = conn.execute(
                text("SELECT last_seq FROM feed_cursors WHERE feed = 'mockbank'")
            ).scalar_one()
            eligible, not_due = conn.execute(
                text("""SELECT count(*) FILTER (WHERE posted_at <= :horizon),
                               count(*) FILTER (WHERE posted_at > :horizon)
                        FROM transfers"""),
                params,
            ).one()
            rows = conn.execute(_RECORD, params).all()
            resolved = conn.execute(_RESOLVE, params).rowcount
            found = {r.issue_type: r.found for r in rows}
            about_transfers = sum(n for t, n in found.items() if t != "unknown_reference")
            summary = {
                "eligible_transfers": eligible,
                "not_yet_due_transfers": not_due,
                "matched_transfers": eligible - about_transfers,
                "found": found,
                "opened": {r.issue_type: r.opened for r in rows if r.opened},
                "resolved": resolved,
            }
            self._hook("before_run_commit")
            conn.execute(
                text("""UPDATE reconciliation_runs
                        SET status = 'completed', summary = CAST(:summary AS jsonb),
                            feed_watermark = :watermark, error = NULL, finished_at = now()
                        WHERE id = :run AND status = 'running'"""),
                {"run": run.id, "summary": json.dumps(summary), "watermark": watermark},
            )
        return summary
