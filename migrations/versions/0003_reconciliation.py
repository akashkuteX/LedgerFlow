"""Settlement events, reconciliation runs and issues, and the simulated bank feed."""

from alembic import op

revision = "0003"
down_revision = "0002"

SQL = """
-- The simulated bank. In production this would be somebody else's system. The app role can
-- only read it; the publisher (scripts/mock_bank.py) connects as the owner.
CREATE SCHEMA mockbank;
CREATE TABLE mockbank.events (
    seq                         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    external_event_id           text NOT NULL,
    external_transfer_reference text NOT NULL,
    currency                    text NOT NULL,
    amount_minor                bigint NOT NULL,
    status                      text NOT NULL,
    occurred_at                 timestamptz NOT NULL,
    corrects_event_id           text
);
GRANT USAGE ON SCHEMA mockbank TO ledger_app;
GRANT SELECT ON mockbank.events TO ledger_app;

-- Currency and reference are deliberately not validated against the ledger: a wrong value
-- is something to report, not something to refuse.
CREATE TABLE settlement_events (
    external_event_id           text PRIMARY KEY CHECK (length(external_event_id) <= 128),
    external_transfer_reference text NOT NULL CHECK (length(external_transfer_reference) <= 128),
    currency                    text NOT NULL,
    amount_minor                bigint NOT NULL,
    status                      text NOT NULL
        CHECK (status IN ('pending', 'settled', 'failed', 'voided')),
    occurred_at                 timestamptz NOT NULL,
    corrects_event_id           text,
    ingested_at                 timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX settlement_events_reference ON settlement_events (external_transfer_reference);
CREATE INDEX settlement_events_corrects ON settlement_events (corrects_event_id)
    WHERE corrects_event_id IS NOT NULL;

-- The same event ID arriving again with different content. The first version is kept above.
CREATE TABLE settlement_event_conflicts (
    external_event_id text NOT NULL REFERENCES settlement_events (external_event_id),
    payload           jsonb NOT NULL,
    ingested_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (external_event_id, payload)
);
CREATE TRIGGER append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON settlement_events
    FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();
CREATE TRIGGER append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON settlement_event_conflicts
    FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();

CREATE TABLE feed_cursors (feed text PRIMARY KEY, last_seq bigint NOT NULL);
INSERT INTO feed_cursors VALUES ('mockbank', 0);

CREATE TABLE reconciliation_runs (
    id             uuid PRIMARY KEY,
    trigger        text NOT NULL CHECK (trigger IN ('manual', 'scheduled')),
    status         text NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'running', 'completed', 'failed')),
    cutoff         timestamptz NOT NULL,
    grace_seconds  int NOT NULL CHECK (grace_seconds >= 0),
    attempts       int NOT NULL DEFAULT 0,
    feed_watermark bigint,
    summary        jsonb,
    error          text,
    requested_at   timestamptz NOT NULL DEFAULT now(),
    started_at     timestamptz,
    finished_at    timestamptz,
    CONSTRAINT completed_has_summary CHECK ((status = 'completed') = (summary IS NOT NULL))
);
CREATE INDEX reconciliation_runs_open ON reconciliation_runs (requested_at)
    WHERE status IN ('queued', 'running');
CREATE INDEX reconciliation_runs_scheduled ON reconciliation_runs (requested_at DESC)
    WHERE trigger = 'scheduled';

CREATE TABLE reconciliation_issues (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    issue_type      text NOT NULL,
    reference       text NOT NULL,
    status          text NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'resolved')),
    evidence        jsonb NOT NULL,
    first_run_id    uuid NOT NULL REFERENCES reconciliation_runs (id),
    last_run_id     uuid NOT NULL REFERENCES reconciliation_runs (id),
    resolved_run_id uuid REFERENCES reconciliation_runs (id),
    opened_at       timestamptz NOT NULL DEFAULT now(),
    resolved_at     timestamptz,
    CONSTRAINT resolution_is_complete CHECK (
        (status = 'resolved') = (resolved_run_id IS NOT NULL)
        AND (status = 'resolved') = (resolved_at IS NOT NULL))
);
-- One open issue per problem. A problem that comes back gets a new row, so history stays.
CREATE UNIQUE INDEX one_open_issue ON reconciliation_issues (issue_type, reference)
    WHERE status = 'open';
CREATE INDEX reconciliation_issues_reference ON reconciliation_issues (reference);
CREATE INDEX reconciliation_issues_status ON reconciliation_issues (status, id);
CREATE TRIGGER no_delete BEFORE DELETE OR TRUNCATE ON reconciliation_issues
    FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();

GRANT SELECT, INSERT ON settlement_events, settlement_event_conflicts, reconciliation_runs,
    reconciliation_issues TO ledger_app;
GRANT SELECT, UPDATE ON feed_cursors TO ledger_app;
GRANT UPDATE (status, attempts, feed_watermark, summary, error, started_at, finished_at)
    ON reconciliation_runs TO ledger_app;
GRANT UPDATE (status, evidence, last_run_id, resolved_run_id, resolved_at)
    ON reconciliation_issues TO ledger_app;
"""


def upgrade() -> None:
    with op.get_bind().connection.cursor() as cursor:
        cursor.execute(SQL)


def downgrade() -> None:
    raise NotImplementedError("Ledger migrations are forward-only.")
