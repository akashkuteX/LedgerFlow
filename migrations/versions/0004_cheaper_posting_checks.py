"""Run the full posting check once per posting instead of four times.

0002 ran it for the journal row, both entries and the transfer row. The journal row's check
alone sees the finished posting at COMMIT. The other triggers only have to stop rows being added
to a posting that was already checked, and a much cheaper test is enough for that:

* A checked posting has exactly two entries and entries cannot be deleted, so any later entry
  makes the count three.
* A checked transfer posting already has its transfer row (unique per posting), and no other
  posting type may have one.

This holds even if a client runs SET CONSTRAINTS ALL IMMEDIATE to trigger the check early.
"""

from alembic import op

revision = "0004"
down_revision = "0003"

SQL = """
DROP TRIGGER check_posting ON journal_entries;
DROP TRIGGER check_posting ON transfers;

CREATE OR REPLACE FUNCTION check_posting() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, public AS $$
BEGIN
    IF (SELECT count(*) FROM public.journal_entries WHERE journal_transaction_id = NEW.id) = 2
       AND EXISTS (
        SELECT 1
        FROM public.journal_entries debit
        JOIN public.journal_entries credit
            ON credit.journal_transaction_id = debit.journal_transaction_id
            AND credit.amount_minor = -debit.amount_minor AND credit.currency = debit.currency
        JOIN public.accounts source ON source.id = debit.account_id
        JOIN public.accounts destination ON destination.id = credit.account_id
        JOIN public.idempotency_requests request
            ON request.journal_transaction_id = debit.journal_transaction_id
            AND request.operation = NEW.type
        LEFT JOIN public.transfers own ON own.journal_transaction_id = NEW.id
        LEFT JOIN public.transfers original ON original.journal_transaction_id = NEW.reverses_id
        WHERE debit.journal_transaction_id = NEW.id AND debit.amount_minor < 0
          AND destination.type = 'customer'
          AND CASE NEW.type
              WHEN 'transfer' THEN source.type = 'customer'
                  AND (own.source_account_id, own.destination_account_id, own.amount_minor,
                       own.currency)
                      = (debit.account_id, credit.account_id, credit.amount_minor, credit.currency)
              WHEN 'funding' THEN source.type = 'system' AND own.id IS NULL
              WHEN 'reversal' THEN own.id IS NULL
                  AND (original.destination_account_id, original.source_account_id,
                       original.amount_minor, original.currency)
                      = (debit.account_id, credit.account_id, credit.amount_minor, credit.currency)
              ELSE false END)
    THEN
        RETURN NULL;
    END IF;
    RAISE EXCEPTION 'invalid % posting %', NEW.type, NEW.id
        USING ERRCODE = 'integrity_constraint_violation';
END $$;

CREATE FUNCTION check_no_late_entry() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, public AS $$
BEGIN
    IF (SELECT count(*) FROM public.journal_entries
        WHERE journal_transaction_id = NEW.journal_transaction_id) <> 2 THEN
        RAISE EXCEPTION 'posting % must have exactly two entries', NEW.journal_transaction_id
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER check_no_late_entry AFTER INSERT ON journal_entries
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_no_late_entry();

CREATE FUNCTION check_transfer_kind() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog, public AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM public.journal_transactions
                   WHERE id = NEW.journal_transaction_id AND type = 'transfer') THEN
        RAISE EXCEPTION 'transfer row on a posting that is not a transfer'
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER check_transfer_kind AFTER INSERT ON transfers
    FOR EACH ROW EXECUTE FUNCTION check_transfer_kind();
REVOKE EXECUTE ON FUNCTION check_no_late_entry(), check_transfer_kind() FROM PUBLIC;
"""


def upgrade() -> None:
    with op.get_bind().connection.cursor() as cursor:
        cursor.execute(SQL)


def downgrade() -> None:
    raise NotImplementedError("Ledger migrations are forward-only.")
