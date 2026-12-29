import os
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text
from app.db import Base, engine
from app.main import app

@pytest.fixture(autouse=True)
def clean_db():
    # Destructive! Test against an isolated database only.
    assert os.getenv("LEDGERFLOW_TEST_DB") == "1", "Set LEDGERFLOW_TEST_DB=1 for an isolated test database"
    Base.metadata.drop_all(bind=engine)
    Base.metadata.create_all(bind=engine)
    yield

@pytest.fixture
def client():
    with TestClient(app) as c:
        yield c

@pytest.fixture
def pair(client):
    a = client.post("/accounts", json={"owner": "Alice", "opening_balance_cents": 100000}).json()
    b = client.post("/accounts", json={"owner": "Bob", "opening_balance_cents": 0}).json()
    return a, b
