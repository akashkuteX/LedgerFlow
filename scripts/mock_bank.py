"""Simulated bank: turns a client-side workload manifest into settlement events.

It works from what the client *intended* (the manifest), never from ledger rows, so agreement
between the two sides means something. Deviations are explicit.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, replace
from datetime import UTC, datetime

from sqlalchemy import Engine, text


@dataclass(frozen=True)
class BankEvent:
    external_event_id: str
    external_transfer_reference: str
    amount_minor: int
    currency: str = "USD"
    status: str = "settled"
    corrects_event_id: str | None = None


def settle(reference: str, amount_minor: int) -> BankEvent:
    """The event a correct bank would send for one intended transfer."""
    return BankEvent(f"evt-{reference}", reference, amount_minor)


def correction(wrong: BankEvent, **changes: object) -> BankEvent:
    """A new event that replaces an earlier one."""
    changed = replace(wrong, **changes)  # type: ignore[arg-type]
    return replace(
        changed,
        external_event_id=f"{wrong.external_event_id}-fix",
        corrects_event_id=wrong.external_event_id,
    )


def publish(owner: Engine, events: Iterable[BankEvent]) -> int:
    """Append to the feed. The table lock makes sequence order match commit order, so a
    reader that remembers the last sequence number cannot skip a slow writer's rows."""
    rows = [vars(e) | {"occurred_at": datetime.now(UTC)} for e in events]
    with owner.begin() as conn:
        conn.execute(text("LOCK TABLE mockbank.events IN SHARE ROW EXCLUSIVE MODE"))
        if rows:
            conn.execute(
                text("""
                    INSERT INTO mockbank.events
                        (external_event_id, external_transfer_reference, currency, amount_minor,
                         status, occurred_at, corrects_event_id)
                    VALUES (:external_event_id, :external_transfer_reference, :currency,
                            :amount_minor, :status, :occurred_at, :corrects_event_id)"""),
                rows,
            )
    return len(rows)
