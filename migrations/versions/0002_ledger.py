"""Ledger schema: accounts, append-only journal, transfers, idempotency, and their guards.

Sign convention: journal_entries.amount_minor is the signed change to that account's balance.
Negative means money leaves the account, positive means money arrives.
"""

from alembic import op

revision = "0002"
down_revision = "0001"

TABLES = """
CREATE TABLE accounts (
    id            uuid PRIMARY KEY,
    owner_scope   text NOT NULL CHECK (length(owner_scope) BETWEEN 1 AND 120),
    type          text NOT NULL CHECK (type IN ('customer', 'system')),
    currency      text NOT NULL CHECK (currency = 'USD'),
    status        text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'closed')),
    balance_minor bigint NOT NULL DEFAULT 0,
    created_at    timestamptz NOT NULL DEFAULT now(),
    -- 10^15 cents per customer; the offset account may mirror 1,000 such accounts.
    CONSTRAINT balance_bounds CHECK (
        (type = 'customer' AND balance_minor BETWEEN 0 AND 1000000000000000)
        OR (type = 'system'
            AND balance_minor BETWEEN -1000000000000000000 AND 1000000000000000000))
) WITH (fillfactor = 70);
CREATE UNIQUE INDEX one_system_account_per_currency ON accounts (currency) WHERE type = 'system';
CREATE INDEX accounts_owner ON accounts (owner_scope);

CREATE TABLE journal_transactions (
    id          uuid PRIMARY KEY,
    type        text NOT NULL CHECK (type IN ('funding', 'transfer', 'reversal')),
    reverses_id uuid UNIQUE REFERENCES journal_transactions (id),
    posted_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT reversal_names_original CHECK ((type = 'reversal') = (reverses_id IS NOT NULL))
);
CREATE INDEX journal_transactions_posted ON journal_transactions (posted_at);

CREATE TABLE journal_entries (
    id                     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    journal_transaction_id uuid NOT NULL REFERENCES journal_transactions (id),
    account_id             uuid NOT NULL REFERENCES accounts (id),
    amount_minor           bigint NOT NULL
        CHECK (amount_minor <> 0 AND abs(amount_minor) <= 1000000000000),
    currency               text NOT NULL CHECK (currency = 'USD'),
    created_at             timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT one_entry_per_account UNIQUE (journal_transaction_id, account_id)
);
CREATE INDEX journal_entries_account_history ON journal_entries (account_id, id DESC);

CREATE TABLE transfers (
    id                     uuid PRIMARY KEY,
    journal_transaction_id uuid NOT NULL UNIQUE REFERENCES journal_transactions (id),
    source_account_id      uuid NOT NULL REFERENCES accounts (id),
    destination_account_id uuid NOT NULL REFERENCES accounts (id),
    amount_minor           bigint NOT NULL CHECK (amount_minor BETWEEN 1 AND 1000000000000),
    currency               text NOT NULL CHECK (currency = 'USD'),
    posted_at              timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT distinct_accounts CHECK (source_account_id <> destination_account_id)
);
CREATE INDEX transfers_posted ON transfers (posted_at);

-- No foreign key to accounts here: it would take account locks before the ordered
-- FOR UPDATE and recreate the v1 deadlock.
CREATE TABLE idempotency_requests (
    scope                  text NOT NULL CHECK (length(scope) BETWEEN 1 AND 120),
    key                    text NOT NULL CHECK (length(key) BETWEEN 1 AND 128),
    operation              text NOT NULL CHECK (operation IN ('funding', 'transfer', 'reversal')),
    fingerprint            text NOT NULL CHECK (length(fingerprint) = 64),
    outcome                text NOT NULL DEFAULT 'pending'
        CHECK (outcome IN ('pending', 'posted', 'rejected')),
    journal_transaction_id uuid UNIQUE REFERENCES journal_transactions (id),
    error_code             text,
    created_at             timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, key),
    CONSTRAINT outcome_is_consistent CHECK (
        (outcome = 'posted') = (journal_transaction_id IS NOT NULL)
        AND (outcome = 'rejected') = (error_code IS NOT NULL))
);
"""

GUARDS = """
-- Append-only: no role, including the table owner, can rewrite history while triggers are on.
CREATE FUNCTION forbid_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % refused', TG_TABLE_NAME, TG_OP
        USING ERRCODE = 'integrity_constraint_violation';
END $$;

CREATE TRIGGER append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON journal_transactions
    FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();
CREATE TRIGGER append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON journal_entries
    FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();
CREATE TRIGGER append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON transfers
    FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();
CREATE TRIGGER no_delete BEFORE DELETE OR TRUNCATE ON idempotency_requests
    FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();
CREATE TRIGGER no_delete BEFORE DELETE OR TRUNCATE ON accounts
    FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();

-- Balances are a projection of the journal: they start at zero and move only when an entry
-- is inserted. The app role has no UPDATE privilege on balance_minor at all.
CREATE FUNCTION guard_account() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.balance_minor <> 0 THEN
            RAISE EXCEPTION 'accounts must open with a zero balance'
                USING ERRCODE = 'integrity_constraint_violation';
        END IF;
    ELSIF (NEW.id, NEW.owner_scope, NEW.type, NEW.currency)
          IS DISTINCT FROM (OLD.id, OLD.owner_scope, OLD.type, OLD.currency) THEN
        RAISE EXCEPTION 'account identity is immutable'
            USING ERRCODE = 'integrity_constraint_violation';
    ELSIF NEW.balance_minor <> OLD.balance_minor AND pg_trigger_depth() < 2 THEN
        RAISE EXCEPTION 'balance_minor changes only through journal entries'
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_account BEFORE INSERT OR UPDATE ON accounts
    FOR EACH ROW EXECUTE FUNCTION guard_account();

CREATE FUNCTION apply_entry() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog, public AS $$
BEGIN
    UPDATE public.accounts SET balance_minor = balance_minor + NEW.amount_minor
        WHERE id = NEW.account_id AND currency = NEW.currency;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'entry does not match an account in %', NEW.currency
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER apply_entry AFTER INSERT ON journal_entries
    FOR EACH ROW EXECUTE FUNCTION apply_entry();

-- Runs at COMMIT for every new journal transaction, entry and transfer. A late entry on an
-- old posting re-checks that posting and fails, because it now has three entries.
CREATE FUNCTION check_posting() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, public AS $$
DECLARE
    posting_id uuid;
    posting    public.journal_transactions;
    debit      record;
    credit     record;
    n          int;
    ok         boolean;
BEGIN
    IF TG_TABLE_NAME = 'journal_transactions' THEN
        posting_id := NEW.id;
    ELSE
        posting_id := NEW.journal_transaction_id;
    END IF;
    SELECT * INTO posting FROM public.journal_transactions WHERE id = posting_id;

    SELECT count(*) INTO n FROM public.journal_entries WHERE journal_transaction_id = posting_id;
    SELECT e.account_id, e.amount_minor, e.currency, a.type INTO debit
        FROM public.journal_entries e JOIN public.accounts a ON a.id = e.account_id
        WHERE e.journal_transaction_id = posting_id AND e.amount_minor < 0 LIMIT 1;
    SELECT e.account_id, e.amount_minor, e.currency, a.type INTO credit
        FROM public.journal_entries e JOIN public.accounts a ON a.id = e.account_id
        WHERE e.journal_transaction_id = posting_id AND e.amount_minor > 0 LIMIT 1;
    ok := n = 2 AND debit.amount_minor = -credit.amount_minor AND debit.currency = credit.currency;

    IF ok AND posting.type = 'transfer' THEN
        ok := debit.type = 'customer' AND credit.type = 'customer' AND EXISTS (
            SELECT 1 FROM public.transfers t
            WHERE t.journal_transaction_id = posting_id
              AND t.source_account_id = debit.account_id
              AND t.destination_account_id = credit.account_id
              AND t.amount_minor = credit.amount_minor AND t.currency = credit.currency);
    ELSIF ok THEN
        ok := NOT EXISTS (
            SELECT 1 FROM public.transfers t WHERE t.journal_transaction_id = posting_id);
        IF posting.type = 'funding' THEN
            ok := ok AND debit.type = 'system' AND credit.type = 'customer';
        ELSE  -- a reversal swaps the original transfer's source and destination
            ok := ok AND EXISTS (
                SELECT 1 FROM public.transfers t
                WHERE t.journal_transaction_id = posting.reverses_id
                  AND t.source_account_id = credit.account_id
                  AND t.destination_account_id = debit.account_id
                  AND t.amount_minor = credit.amount_minor AND t.currency = credit.currency);
        END IF;
    END IF;

    ok := ok AND EXISTS (
        SELECT 1 FROM public.idempotency_requests r
        WHERE r.journal_transaction_id = posting_id AND r.operation = posting.type);
    IF ok IS NOT TRUE THEN
        RAISE EXCEPTION 'invalid % posting %', posting.type, posting_id
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER check_posting AFTER INSERT ON journal_transactions
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_posting();
CREATE CONSTRAINT TRIGGER check_posting AFTER INSERT ON journal_entries
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_posting();
CREATE CONSTRAINT TRIGGER check_posting AFTER INSERT ON transfers
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_posting();

-- A key is decided once, in the transaction that reserved it.
CREATE FUNCTION guard_idempotency() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.outcome <> 'pending' OR (NEW.scope, NEW.key, NEW.operation, NEW.fingerprint)
       IS DISTINCT FROM (OLD.scope, OLD.key, OLD.operation, OLD.fingerprint) THEN
        RAISE EXCEPTION 'idempotency outcome is final'
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_idempotency BEFORE UPDATE ON idempotency_requests
    FOR EACH ROW EXECUTE FUNCTION guard_idempotency();

CREATE FUNCTION check_idempotency_decided() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, public AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.idempotency_requests
               WHERE scope = NEW.scope AND key = NEW.key AND outcome = 'pending') THEN
        RAISE EXCEPTION 'undecided idempotency request at commit'
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER check_decided AFTER INSERT ON idempotency_requests
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_idempotency_decided();
"""

GRANTS = """
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA public FROM PUBLIC;
GRANT SELECT ON accounts, journal_transactions, journal_entries, transfers, idempotency_requests
    TO ledger_app;
GRANT INSERT (id, owner_scope, type, currency) ON accounts TO ledger_app;
-- SELECT ... FOR UPDATE needs UPDATE on some column; status is the only one granted.
GRANT UPDATE (status) ON accounts TO ledger_app;
GRANT INSERT ON journal_transactions, journal_entries, transfers, idempotency_requests
    TO ledger_app;
GRANT UPDATE (outcome, journal_transaction_id, error_code) ON idempotency_requests TO ledger_app;

INSERT INTO accounts (id, owner_scope, type, currency)
    VALUES ('00000000-0000-0000-0000-000000000001', 'ledgerflow:system', 'system', 'USD');
"""


def upgrade() -> None:
    # The raw cursor with no parameters leaves the % signs in PL/pgSQL messages alone.
    with op.get_bind().connection.cursor() as cursor:
        for block in (TABLES, GUARDS, GRANTS):
            cursor.execute(block)


def downgrade() -> None:
    raise NotImplementedError("Ledger migrations are forward-only.")
