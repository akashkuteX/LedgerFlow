"""Baseline: lock down the public schema for the runtime role."""

from alembic import op

revision = "0001"
down_revision = None


def upgrade() -> None:
    op.execute("REVOKE ALL ON SCHEMA public FROM PUBLIC")
    op.execute("GRANT USAGE ON SCHEMA public TO ledger_app")


def downgrade() -> None:
    raise NotImplementedError("Ledger migrations are forward-only.")
