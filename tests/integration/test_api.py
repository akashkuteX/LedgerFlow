from collections.abc import Iterator
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from conftest import TestDatabase
from fastapi.testclient import TestClient

from ledgerflow.config import ApiKey, Settings
from ledgerflow.main import create_app

KEYS = {
    "alice": ApiKey("alice-key-0000000", "client", "alice"),
    "bob": ApiKey("bob-key-000000000", "client", "bob"),
    "eve": ApiKey("eve-key-000000000", "client", "eve"),
    "admin": ApiKey("admin-key-0000000", "admin", "ops"),
}


class Api:
    def __init__(self, client: TestClient) -> None:
        self.client = client

    def __call__(self, who: str | None, method: str, path: str, **kwargs: Any) -> Any:
        headers = kwargs.pop("headers", {})
        if who:
            headers["Authorization"] = f"Bearer {KEYS[who].key}"
        if key := kwargs.pop("key", None):
            headers["Idempotency-Key"] = key
        return self.client.request(method, path, headers=headers, **kwargs)

    def account(self, owner: str, funds: int = 0) -> str:
        created = self("admin", "POST", "/v1/accounts", json={"owner_scope": owner})
        assert created.status_code == 201 and created.json()["balance_minor"] == 0
        account_id = str(created.json()["id"])
        if funds:
            body = {"account_id": account_id, "amount_minor": funds, "currency": "USD"}
            funded = self("admin", "POST", "/v1/admin/funding", json=body, key=uuid4().hex)
            assert funded.status_code == 201
        return account_id

    def transfer(self, who: str, src: str, dst: str, amount: Any, key: str, **kw: Any) -> Any:
        body = {
            "source_account_id": src,
            "destination_account_id": dst,
            "amount_minor": amount,
            "currency": "USD",
        }
        return self(who, "POST", "/v1/transfers", json=body, key=key, **kw)


@pytest.fixture
def api(db: TestDatabase, tmp_path: Path) -> Iterator[Api]:
    settings = Settings(
        database_url=db.app_url,
        api_keys=tuple(KEYS.values()),
        env="test",
        failpoint_token="fault",
        failpoint_dir=str(tmp_path),
    )
    with TestClient(create_app(settings)) as client:
        yield Api(client)


def test_transfer_and_replay(api: Api) -> None:
    a, b = api.account("alice", 10_000), api.account("bob")
    first = api.transfer("alice", a, b, 2_500, "k1")
    again = api.transfer("alice", a, b, 2_500, "k1")
    assert first.status_code == again.status_code == 201
    assert first.json() == again.json()
    assert "Idempotent-Replay" not in first.headers
    assert again.headers["Idempotent-Replay"] == "true"
    conflict = api.transfer("alice", a, b, 1, "k1")
    assert (conflict.status_code, conflict.json()["error"]["code"]) == (
        409,
        "idempotency_key_conflict",
    )
    assert api("alice", "GET", f"/v1/accounts/{a}").json()["balance_minor"] == 7_500


def test_rejection_is_stable_and_marked_on_replay(api: Api) -> None:
    a, b = api.account("alice", 5), api.account("bob")
    for replay in (None, "true"):
        response = api.transfer("alice", a, b, 6, "k")
        assert (response.status_code, response.json()["error"]["code"]) == (
            422,
            "insufficient_funds",
        )
        assert response.headers.get("Idempotent-Replay") == replay


@pytest.mark.parametrize("amount", [0, -5, 1.5, 1.0, "100", True, None, 10**12 + 1, 10**30])
def test_bad_amounts(api: Api, amount: Any) -> None:
    a, b = api.account("alice", 100), api.account("bob")
    assert api.transfer("alice", a, b, amount, "k").status_code == 422
    # The key was not consumed by the invalid request.
    assert api.transfer("alice", a, b, 1, "k").status_code == 201


def test_bad_requests(api: Api) -> None:
    a, b = api.account("alice", 100), api.account("bob")
    assert api.transfer("alice", a, a, 1, "k").status_code == 422
    assert api.transfer("alice", a, "nope", 1, "k").status_code == 422
    assert api.transfer("alice", a, b, 1, "k" * 129).status_code == 422
    assert api.transfer("alice", a, b, 1, "").status_code == 422
    assert api.transfer("alice", a, str(uuid4()), 1, "k").status_code == 404
    body = {"source_account_id": a, "destination_account_id": b, "amount_minor": 1}
    assert api("alice", "POST", "/v1/transfers", json=body, key="x").status_code == 422
    extra = body | {"currency": "USD", "note": "?"}
    assert api("alice", "POST", "/v1/transfers", json=extra, key="x").status_code == 422
    euros = body | {"currency": "EUR"}
    assert api("alice", "POST", "/v1/transfers", json=euros, key="x").status_code == 422
    huge = api("alice", "POST", "/v1/transfers", content=b"x" * 20_000, key="x")
    assert huge.status_code == 413
    assert api("alice", "GET", f"/v1/accounts/{a}").json()["balance_minor"] == 100


def test_authentication_and_authorization(api: Api) -> None:
    a, b = api.account("alice", 100), api.account("bob")
    transfer = api.transfer("alice", a, b, 1, "k").json()["id"]
    assert api(None, "GET", f"/v1/accounts/{a}").status_code == 401
    wrong = api(None, "GET", f"/v1/accounts/{a}", headers={"Authorization": "Bearer nope"})
    assert wrong.status_code == 401
    assert api.transfer("bob", a, b, 1, "steal").status_code == 404
    for path in (f"/v1/accounts/{a}", f"/v1/accounts/{a}/entries", f"/v1/transfers/{transfer}"):
        assert api("alice", "GET", path).status_code == 200
        assert api("admin", "GET", path).status_code == 200
        assert api("eve", "GET", path).status_code == 404
    assert api("bob", "GET", f"/v1/transfers/{transfer}").status_code == 200
    funding = {"account_id": a, "amount_minor": 1, "currency": "USD"}
    for method, path, body in (
        ("POST", "/v1/accounts", {"owner_scope": "alice"}),
        ("POST", "/v1/admin/funding", funding),
        ("POST", f"/v1/transfers/{transfer}/reversal", None),
        ("GET", "/metrics", None),
    ):
        assert api("alice", method, path, json=body, key="z").status_code == 403
        assert api(None, method, path, json=body, key="z").status_code == 401


def test_reversal(api: Api) -> None:
    a, b = api.account("alice", 100), api.account("bob")
    transfer = api.transfer("alice", a, b, 40, "k").json()["id"]
    path = f"/v1/transfers/{transfer}/reversal"
    assert api("admin", "POST", path, key="r1").json()["type"] == "reversal"
    assert api("admin", "POST", path, key="r2").status_code == 409
    assert api("alice", "GET", f"/v1/accounts/{a}").json()["balance_minor"] == 100


def test_pagination_is_complete_and_stable_during_inserts(api: Api) -> None:
    a, b = api.account("alice", 1_000), api.account("bob")
    ids = [api.transfer("alice", a, b, n, f"k{n}").json() for n in range(1, 12)]
    expected = [t["journal_transaction_id"] for t in reversed(ids)]
    seen: list[str] = []
    cursor = None
    while True:
        params = {"limit": 5} | ({"cursor": cursor} if cursor else {})
        page = api("alice", "GET", f"/v1/accounts/{a}/entries", params=params).json()
        seen += [e["journal_transaction_id"] for e in page["entries"]]
        api.transfer("alice", a, b, 1, f"late{len(seen)}")  # must not shift later pages
        cursor = page["next_cursor"]
        if not cursor:
            break
    assert seen[:-1] == expected and len(seen) == 12  # 11 transfers and the funding entry
    bad = api("alice", "GET", f"/v1/accounts/{a}/entries", params={"cursor": "x"})
    assert bad.status_code == 422
    big = api("alice", "GET", f"/v1/accounts/{a}/entries", params={"limit": 201})
    assert big.status_code == 422


def test_response_lost_after_commit(api: Api, tmp_path: Path) -> None:
    a, b = api.account("alice", 100), api.account("bob")
    fault = {"X-Failpoint": "fault:t1:after_commit:error"}
    lost = api.transfer("alice", a, b, 10, "k", headers=fault)
    assert lost.status_code == 500 and lost.json()["error"]["code"] == "internal_error"
    assert (tmp_path / "t1.reached").exists()
    retry = api.transfer("alice", a, b, 10, "k")
    assert retry.status_code == 201 and retry.headers["Idempotent-Replay"] == "true"
    assert api("alice", "GET", f"/v1/accounts/{a}").json()["balance_minor"] == 90


def test_failpoints_need_the_token_and_the_test_environment(api: Api, tmp_path: Path) -> None:
    a, b = api.account("alice", 100), api.account("bob")
    guess = {"X-Failpoint": "wrong:t2:after_commit:error"}
    assert api.transfer("alice", a, b, 10, "k", headers=guess).status_code == 201
    assert not list(tmp_path.iterdir())
    for env in ("development", "benchmark", "production"):
        with pytest.raises(ValueError):
            Settings(database_url="x", env=env, failpoint_token="fault")


def test_logs_and_metrics_do_not_leak(api: Api, caplog: pytest.LogCaptureFixture) -> None:
    from ledgerflow.observability.logs import JsonFormatter, logger

    logger.addHandler(caplog.handler)
    try:
        a, b = api.account("alice", 100), api.account("bob")
        api.transfer("alice", a, b, 10, "very-secret-key", headers={"X-Request-ID": "req-1"})
    finally:
        logger.removeHandler(caplog.handler)
    lines = "\n".join(JsonFormatter().format(r) for r in caplog.records)
    assert '"request_id": "req-1"' in lines and '"route": "/v1/transfers"' in lines
    scraped = api("admin", "GET", "/metrics").text
    assert 'ledgerflow_postings_total{operation="transfer",outcome="committed"}' in scraped
    for secret in ("very-secret-key", KEYS["alice"].key, a, b):
        assert secret not in lines and secret not in scraped


def test_openapi_documents_the_contract(api: Api) -> None:
    spec = api.client.get("/openapi.json").json()
    post = spec["paths"]["/v1/transfers"]["post"]
    assert {"201", "401", "404", "409", "422", "503"} <= set(post["responses"])
    assert [p["name"] for p in post["parameters"]] == ["Idempotency-Key"]
