"""Post through one database function, and take journal write access away from the app role.

The function runs the whole contract: claim the key, lock accounts in ID order, check, write.
Calling it is one statement and so one transaction, which saves three round trips. All
constraints and triggers from 0002 still apply to what it writes.
"""

from alembic import op

revision = "0004"
down_revision = "0003"

SQL = """
CREATE FUNCTION post_ledger(
    p_scope text, p_key text, p_operation text, p_fingerprint text,
    p_source uuid, p_destination uuid, p_amount bigint, p_currency text,
    p_reverses_transfer uuid, p_journal_id uuid, p_transfer_id uuid
) RETURNS TABLE (
    outcome text, replayed boolean, error_code text, id uuid, journal_transaction_id uuid,
    type text, source_account_id uuid, destination_account_id uuid, amount_minor bigint,
    currency text, posted_at timestamptz
) LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
#variable_conflict use_column
DECLARE
    request     public.idempotency_requests;
    original    public.transfers;
    account     public.accounts;
    source      public.accounts;
    destination public.accounts;
    rejection   text;
    reverses    uuid;
    at          timestamptz;
BEGIN
    -- 1. The key. Waits here, holding no other lock, while another transaction owns it.
    INSERT INTO public.idempotency_requests (scope, key, operation, fingerprint)
        VALUES (p_scope, p_key, p_operation, p_fingerprint)
        ON CONFLICT (scope, key) DO NOTHING;
    IF NOT FOUND THEN
        -- A new statement, so a new snapshot: the winner's committed row is visible.
        SELECT * INTO STRICT request FROM public.idempotency_requests r
            WHERE r.scope = p_scope AND r.key = p_key;
        IF request.fingerprint <> p_fingerprint THEN
            RETURN QUERY SELECT 'conflict', true, 'idempotency_key_conflict', NULL::uuid,
                NULL::uuid, NULL, NULL::uuid, NULL::uuid, NULL::bigint, NULL, NULL::timestamptz;
        ELSIF request.outcome = 'rejected' THEN
            RETURN QUERY SELECT 'rejected', true, request.error_code, NULL::uuid,
                NULL::uuid, NULL, NULL::uuid, NULL::uuid, NULL::bigint, NULL, NULL::timestamptz;
        ELSE
            RETURN QUERY
                SELECT 'posted', true, NULL, coalesce(t.id, j.id), j.id, j.type, d.account_id,
                       c.account_id, c.amount_minor, c.currency, j.posted_at
                FROM public.journal_transactions j
                JOIN public.journal_entries d
                    ON d.journal_transaction_id = j.id AND d.amount_minor < 0
                JOIN public.journal_entries c
                    ON c.journal_transaction_id = j.id AND c.amount_minor > 0
                LEFT JOIN public.transfers t ON t.journal_transaction_id = j.id
                WHERE j.id = request.journal_transaction_id;
        END IF;
        RETURN;
    END IF;

    IF p_operation = 'reversal' THEN
        SELECT * INTO original FROM public.transfers t WHERE t.id = p_reverses_transfer;
        IF NOT FOUND THEN
            rejection := 'transfer_not_found';
        END IF;
        p_source := original.destination_account_id;
        p_destination := original.source_account_id;
        p_amount := original.amount_minor;
        p_currency := original.currency;
        reverses := original.journal_transaction_id;
    END IF;

    IF rejection IS NULL THEN
        -- 2. Both accounts, in ascending ID order whatever the direction of the transfer.
        FOR account IN
            SELECT * FROM public.accounts a WHERE a.id IN (p_source, p_destination)
            ORDER BY a.id FOR UPDATE
        LOOP
            IF account.id = p_source THEN source := account; ELSE destination := account; END IF;
        END LOOP;
        -- 3. Decide on rows nobody else can change until we commit. An account the caller may
        -- not use looks exactly like one that does not exist.
        rejection := CASE
            WHEN source.id IS NULL OR destination.id IS NULL
                OR destination.type <> 'customer'
                OR source.type <> CASE p_operation WHEN 'funding' THEN 'system' ELSE 'customer' END
                OR (p_operation = 'transfer' AND source.owner_scope <> p_scope)
                THEN 'account_not_found'
            WHEN p_operation = 'reversal' AND EXISTS (
                SELECT 1 FROM public.journal_transactions j WHERE j.reverses_id = reverses)
                THEN 'already_reversed'
            WHEN 'closed' IN (source.status, destination.status) THEN 'account_closed'
            WHEN source.type = 'customer' AND source.balance_minor < p_amount
                THEN 'insufficient_funds'
            WHEN destination.balance_minor + p_amount > 1000000000000000
                THEN 'balance_limit_exceeded'
        END;
    END IF;
    IF rejection IS NOT NULL THEN
        UPDATE public.idempotency_requests r SET outcome = 'rejected', error_code = rejection
            WHERE r.scope = p_scope AND r.key = p_key;
        RETURN QUERY SELECT 'rejected', false, rejection, NULL::uuid, NULL::uuid, NULL,
            NULL::uuid, NULL::uuid, NULL::bigint, NULL, NULL::timestamptz;
        RETURN;
    END IF;

    -- 4. Write. The entry trigger moves the balances; check_posting verifies it all at COMMIT.
    INSERT INTO public.journal_transactions AS j (id, type, reverses_id)
        VALUES (p_journal_id, p_operation, reverses) RETURNING j.posted_at INTO at;
    INSERT INTO public.journal_entries
        (journal_transaction_id, account_id, amount_minor, currency)
        VALUES (p_journal_id, p_source, -p_amount, p_currency),
               (p_journal_id, p_destination, p_amount, p_currency);
    IF p_operation = 'transfer' THEN
        INSERT INTO public.transfers (id, journal_transaction_id, source_account_id,
                                      destination_account_id, amount_minor, currency, posted_at)
            VALUES (p_transfer_id, p_journal_id, p_source, p_destination, p_amount, p_currency, at);
    END IF;
    UPDATE public.idempotency_requests r
        SET outcome = 'posted', journal_transaction_id = p_journal_id
        WHERE r.scope = p_scope AND r.key = p_key;
    RETURN QUERY SELECT 'posted', false, NULL,
        CASE p_operation WHEN 'transfer' THEN p_transfer_id ELSE p_journal_id END, p_journal_id,
        p_operation, p_source, p_destination, p_amount, p_currency, at;
END $$;

REVOKE EXECUTE ON FUNCTION post_ledger FROM PUBLIC;
GRANT EXECUTE ON FUNCTION post_ledger TO ledger_app;
-- From here on the function is the app role's only way to write money.
REVOKE INSERT ON journal_transactions, journal_entries, transfers, idempotency_requests
    FROM ledger_app;
REVOKE UPDATE (outcome, journal_transaction_id, error_code) ON idempotency_requests
    FROM ledger_app;
REVOKE UPDATE (status) ON accounts FROM ledger_app;
"""


def upgrade() -> None:
    with op.get_bind().connection.cursor() as cursor:
        cursor.execute(SQL)


def downgrade() -> None:
    raise NotImplementedError("Ledger migrations are forward-only.")
