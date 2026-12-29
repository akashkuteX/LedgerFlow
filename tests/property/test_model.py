"""Random operation sequences compared with an independent in-memory integer model."""

from conftest import ADMIN, Bank
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from ledgerflow.domain.errors import LedgerError
from ledgerflow.domain.models import SYSTEM_ACCOUNT_ID, Command, Principal

OWNERS = ["alice", "bob", "carol"]
account = st.integers(0, 3)  # index 3 is an account that does not exist
transfer = st.tuples(
    st.just("transfer"), account, account, st.integers(1, 150), st.sampled_from(OWNERS)
)
funding = st.tuples(st.just("funding"), st.just(0), account, st.integers(1, 100), st.just("ops"))
steps = st.lists(st.tuples(st.one_of(transfer, funding), st.integers(0, 7)), max_size=30)


@settings(
    max_examples=60,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(steps=steps)
def test_service_matches_model(bank: Bank, steps: list) -> None:  # type: ignore[type-arg]
    from uuid import uuid4

    run = uuid4().hex
    ids = [bank.account(owner) for owner in OWNERS] + [uuid4()]
    balances = [0, 0, 0]
    decided: dict[tuple[str, int], tuple[object, str, object]] = {}
    system_before = bank.balance(SYSTEM_ACCOUNT_ID)

    for operation, key in steps:
        kind, src, dst, amount, who = operation
        if kind == "transfer" and src == dst:
            continue
        # What should happen, worked out without the service.
        seen = decided.get((who, key))
        if seen and seen[0] != operation:
            expected = "idempotency_key_conflict"
        elif seen:
            expected = seen[1]
        elif dst == 3 or (kind == "transfer" and (src == 3 or OWNERS[src] != who)):
            expected = "account_not_found"
        elif kind == "transfer" and balances[src] < amount:
            expected = "insufficient_funds"
        else:
            expected = "posted"
            balances[dst] += amount
            if kind == "transfer":
                balances[src] -= amount

        source = SYSTEM_ACCOUNT_ID if kind == "funding" else ids[src]
        principal = ADMIN if kind == "funding" else Principal("client", who)
        command = Command(kind, source, ids[dst], amount)
        posting_id: object = None
        try:
            result = bank.service.execute(principal, f"{run}-{key}", command)
            actual, posting_id = "posted", result.posting.id
            assert result.replayed == bool(seen)
        except LedgerError as exc:
            actual = exc.code
        assert actual == expected
        if seen and expected == "posted":
            assert posting_id == seen[2]
        if not seen:
            decided[(who, key)] = (operation, expected, posting_id)

    assert [bank.balance(i) for i in ids[:3]] == balances
    assert bank.balance(SYSTEM_ACCOUNT_ID) == system_before - sum(balances)
