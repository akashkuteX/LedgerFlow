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

from ledgerflow.audit import audit
from ledgerflow.config import Settings
from ledgerflow.db.engine import make_engine
from ledgerflow.domain.models import SYSTEM_ACCOUNT_ID, Command, PostingResult, Principal
from ledgerflow.repositories import ledger as repo
from ledgerflow.services.posting import PostingService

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


def run_audit(db: TestDatabase) -> dict:
    engine = create_engine(db.owner_url, poolclass=pool.NullPool)
    with engine.connect() as conn:
        return audit(conn)


@pytest.fixture
def db(template_db: str, request: pytest.FixtureRequest) -> Iterator[TestDatabase]:
    """A fresh database. The full SQL audit runs after every test that uses it, except
    negative controls marked ``corrupts``."""
    name = f"{PREFIX}{uuid.uuid4().hex[:16]}"
    _admin(f'CREATE DATABASE "{name}" TEMPLATE "{template_db}" OWNER ledger_owner')
    database = TestDatabase(name)
    try:
        yield database
        if not request.node.get_closest_marker("corrupts"):
            report = run_audit(database)
            assert report["ok"], report["checks"]
    finally:
        _drop(name)


@pytest.fixture
def owner_engine(db: TestDatabase) -> Iterator[Engine]:
    engine = create_engine(db.owner_url, poolclass=pool.NullPool)
    yield engine
    engine.dispose()


ADMIN = Principal("admin", "ops")
ALICE = Principal("client", "alice")
BOB = Principal("client", "bob")


class Bank:
    """Test helper around the real service, using the restricted app role."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine
        self.service = PostingService(engine)

    def account(self, owner: str = "alice", funds: int = 0) -> uuid.UUID:
        with self.engine.begin() as conn:
            account_id = repo.insert_account(conn, owner).id
        if funds:
            self.fund(account_id, funds)
        return account_id

    def fund(self, account_id: uuid.UUID, amount: int) -> PostingResult:
        command = Command("funding", SYSTEM_ACCOUNT_ID, account_id, amount)
        return self.service.execute(ADMIN, f"fund-{uuid.uuid4()}", command)

    def transfer(
        self,
        source: uuid.UUID,
        destination: uuid.UUID,
        amount: int,
        key: str | None = None,
        who: Principal = ALICE,
    ) -> PostingResult:
        command = Command("transfer", source, destination, amount)
        return self.service.execute(who, key or str(uuid.uuid4()), command)

    def balance(self, account_id: uuid.UUID) -> int:
        with self.engine.connect() as conn:
            account = repo.find_account(conn, account_id)
        assert account is not None
        return account.balance_minor

    def scalar(self, sql: str, **params: object) -> object:
        with self.engine.connect() as conn:
            return conn.execute(text(sql), params).scalar()

    def count(self, table: str) -> int:
        return int(str(self.scalar(f"SELECT count(*) FROM {table}")))


@pytest.fixture
def bank(db: TestDatabase) -> Iterator[Bank]:
    engine = make_engine(Settings(database_url=db.app_url, pool_size=20))
    yield Bank(engine)
    engine.dispose()
