"""Create and drop throwaway databases. Refuses to touch any name it did not make."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import URL, create_engine, make_url, pool, text

ROOT = Path(__file__).resolve().parent.parent
PREFIX = "ledgerflow_disposable_"


@dataclass(frozen=True)
class Disposable:
    admin: URL
    name: str

    def url(self, user: str) -> str:
        """URL for one of the synthetic local roles, whose password equals its name."""
        password = self.admin.password if user == self.admin.username else user
        url = self.admin.set(username=user, password=password, database=self.name)
        return url.render_as_string(hide_password=False)


@contextmanager
def disposable_database(admin_url: str, purpose: str) -> Iterator[Disposable]:
    admin = make_url(admin_url)
    name = f"{PREFIX}{purpose}_{uuid.uuid4().hex[:8]}"
    engine = create_engine(admin, isolation_level="AUTOCOMMIT", poolclass=pool.NullPool)

    def run(sql: str) -> None:
        with engine.connect() as conn:
            conn.execute(text(sql))

    run(f'CREATE DATABASE "{name}" OWNER ledger_owner')
    try:
        database = Disposable(admin, name)
        config = Config()
        config.set_main_option("script_location", str(ROOT / "migrations"))
        config.attributes["url"] = database.url("ledger_owner")
        command.upgrade(config, "head")
        yield database
    finally:
        assert name.startswith(PREFIX)
        run(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
