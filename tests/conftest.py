"""Every database test runs against real PostgreSQL in its own throwaway database.

A migrated template is built once per pytest worker and cloned per test, so tests are
isolated, can run in parallel, and never need to delete from append-only tables.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import Engine, create_engine, make_url, pool, text

ROOT = Path(__file__).resolve().parent.parent
PREFIX = "ledgerflow_test_"
ADMIN_URL = make_url(
    os.getenv(
        "LEDGERFLOW_TEST_ADMIN_URL",
        "postgresql+psycopg://postgres:postgres@127.0.0.1:55434/postgres",
    )
)


def _admin(sql: str) -> None:
    engine = create_engine(ADMIN_URL, isolation_level="AUTOCOMMIT", poolclass=pool.NullPool)
    with engine.connect() as conn:
        conn.execute(text(sql))


def _drop(name: str) -> None:
    assert name.startswith(PREFIX), "refusing to drop a database the tests did not create"
    _admin(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')


@dataclass(frozen=True)
class TestDatabase:
    __test__ = False
    name: str

    def url(self, user: str) -> str:
        url = ADMIN_URL.set(username=user, password=user, database=self.name)
        return url.render_as_string(hide_password=False)

    @property
    def app_url(self) -> str:
        return self.url("ledger_app")

    @property
    def owner_url(self) -> str:
        return self.url("ledger_owner")

    @property
    def superuser_url(self) -> str:
        return self.url("postgres")


@pytest.fixture(scope="session")
def template_db() -> Iterator[str]:
    name = f"{PREFIX}tmpl_{uuid.uuid4().hex[:12]}"
    _admin(f'CREATE DATABASE "{name}" OWNER ledger_owner')
    try:
        config = Config()
        config.set_main_option("script_location", str(ROOT / "migrations"))
        config.attributes["url"] = TestDatabase(name).owner_url
        command.upgrade(config, "head")
        yield name
    finally:
        _drop(name)


@pytest.fixture
def db(template_db: str) -> Iterator[TestDatabase]:
    name = f"{PREFIX}{uuid.uuid4().hex[:16]}"
    _admin(f'CREATE DATABASE "{name}" TEMPLATE "{template_db}" OWNER ledger_owner')
    try:
        yield TestDatabase(name)
    finally:
        _drop(name)


@pytest.fixture
def owner_engine(db: TestDatabase) -> Iterator[Engine]:
    engine = create_engine(db.owner_url, poolclass=pool.NullPool)
    yield engine
    engine.dispose()
