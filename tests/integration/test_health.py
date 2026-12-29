from fastapi.testclient import TestClient

from ledgerflow.config import Settings
from ledgerflow.main import create_app


def test_live_and_ready(db) -> None:
    with TestClient(create_app(Settings(database_url=db.app_url))) as client:
        assert client.get("/health/live").status_code == 200
        assert client.get("/health/ready").json() == {"status": "ready"}


def test_liveness_survives_a_dead_database_but_readiness_does_not() -> None:
    settings = Settings(database_url="postgresql+psycopg://x:x@127.0.0.1:1/x")
    with TestClient(create_app(settings)) as client:
        assert client.get("/health/live").status_code == 200
        assert client.get("/health/ready").status_code == 503
