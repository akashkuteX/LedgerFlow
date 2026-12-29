"""Plain value types shared by services and the API."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

SYSTEM_ACCOUNT_ID = UUID("00000000-0000-0000-0000-000000000001")
CURRENCY = "USD"
MAX_AMOUNT_MINOR = 10**12
MAX_CUSTOMER_BALANCE_MINOR = 10**15


@dataclass(frozen=True)
class Principal:
    role: str
    scope: str

    @property
    def is_admin(self) -> bool:
        return self.role == "admin"


@dataclass(frozen=True)
class Account:
    id: UUID
    owner_scope: str
    type: str
    currency: str
    status: str
    balance_minor: int
    created_at: datetime


@dataclass(frozen=True)
class Posting:
    """A committed posting. ``id`` is the transfer ID, or the journal ID for other types."""

    id: UUID
    journal_transaction_id: UUID
    type: str
    source_account_id: UUID
    destination_account_id: UUID
    amount_minor: int
    currency: str
    posted_at: datetime


@dataclass(frozen=True)
class PostingResult:
    posting: Posting
    replayed: bool


@dataclass(frozen=True)
class Command:
    """A request to move money. ``reverses`` is set only for reversals."""

    operation: str
    source: UUID | None = None
    destination: UUID | None = None
    amount_minor: int = 0
    currency: str = CURRENCY
    reverses: UUID | None = None

    def __post_init__(self) -> None:
        if self.operation == "reversal":
            if self.reverses is None:
                raise ValueError("a reversal needs the original transfer")
            return
        if type(self.amount_minor) is not int or not 0 < self.amount_minor <= MAX_AMOUNT_MINOR:
            raise ValueError("amount_minor must be a positive integer within bounds")
        if self.currency != CURRENCY:
            raise ValueError("unsupported currency")
        if self.source is None or self.destination is None or self.source == self.destination:
            raise ValueError("source and destination must be two different accounts")

    def fingerprint(self, scope: str) -> str:
        """Versioned hash of everything that defines this request."""
        parts = ["v1", scope, self.operation, str(self.source), str(self.destination)]
        parts += [self.amount_minor, self.currency, str(self.reverses)]  # type: ignore[list-item]
        return hashlib.sha256(json.dumps(parts, separators=(",", ":")).encode()).hexdigest()
