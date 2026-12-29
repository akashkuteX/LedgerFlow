from uuid import uuid4

import pytest

from ledgerflow.domain.models import MAX_AMOUNT_MINOR, Command

A, B = uuid4(), uuid4()


@pytest.mark.parametrize("amount", [0, -1, MAX_AMOUNT_MINOR + 1, 1.0, True, "5"])
def test_bad_amounts_are_rejected(amount: object) -> None:
    with pytest.raises(ValueError):
        Command("transfer", A, B, amount)  # type: ignore[arg-type]


def test_bad_accounts_currency_and_reversal_are_rejected() -> None:
    for make in (
        lambda: Command("transfer", A, A, 1),
        lambda: Command("transfer", A, None, 1),
        lambda: Command("transfer", A, B, 1, "EUR"),
        lambda: Command("reversal"),
    ):
        with pytest.raises(ValueError):
            make()


def test_fingerprint_covers_every_field() -> None:
    base = Command("transfer", A, B, 5)
    assert base.fingerprint("x") == Command("transfer", A, B, 5).fingerprint("x")
    others = [
        base.fingerprint("y"),
        Command("funding", A, B, 5).fingerprint("x"),
        Command("transfer", B, A, 5).fingerprint("x"),
        Command("transfer", A, B, 6).fingerprint("x"),
        Command("reversal", reverses=A).fingerprint("x"),
        Command("reversal", reverses=B).fingerprint("x"),
    ]
    assert len({base.fingerprint("x"), *others}) == 7
