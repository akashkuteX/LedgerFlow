"""Request and response bodies. Unknown fields and non-integer money are refused."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StrictInt, model_validator

from ledgerflow.domain.models import MAX_AMOUNT_MINOR, Account, Posting

Amount = Annotated[
    StrictInt, Field(gt=0, le=MAX_AMOUNT_MINOR, description="US cents.", examples=[2500])
]
Currency = Literal["USD"]


class Request(BaseModel):
    model_config = ConfigDict(extra="forbid")


class AccountCreate(Request):
    owner_scope: str = Field(
        pattern=r"^[A-Za-z0-9._-]{1,120}$",
        description="Scope of the client that will own the account.",
        examples=["alice"],
    )
    currency: Currency = "USD"


class AccountRead(BaseModel):
    id: UUID
    owner_scope: str
    currency: str
    status: str
    balance_minor: int
    created_at: datetime

    @classmethod
    def of(cls, a: Account) -> Self:
        return cls.model_construct(
            id=a.id,
            owner_scope=a.owner_scope,
            currency=a.currency,
            status=a.status,
            balance_minor=a.balance_minor,
            created_at=a.created_at,
        )


class TransferCreate(Request):
    source_account_id: UUID
    destination_account_id: UUID
    amount_minor: Amount
    currency: Currency

    @model_validator(mode="after")
    def accounts_differ(self) -> Self:
        if self.source_account_id == self.destination_account_id:
            raise ValueError("source and destination must differ")
        return self


class FundingCreate(Request):
    account_id: UUID
    amount_minor: Amount
    currency: Currency


class PostingRead(BaseModel):
    id: UUID
    journal_transaction_id: UUID
    type: str
    source_account_id: UUID
    destination_account_id: UUID
    amount_minor: int
    currency: str
    posted_at: datetime

    @classmethod
    def of(cls, p: Posting) -> Self:
        return cls.model_construct(**vars(p))


class EntryRead(BaseModel):
    id: int
    journal_transaction_id: UUID
    amount_minor: int = Field(description="Signed change to the balance, in cents.")
    currency: str
    created_at: datetime


class EntryPage(BaseModel):
    entries: list[EntryRead]
    next_cursor: str | None = Field(description="Pass as `cursor` for older entries.")


class ErrorBody(BaseModel):
    code: str
    message: str
    detail: list[dict[str, str]] | None = None


class ErrorRead(BaseModel):
    error: ErrorBody
