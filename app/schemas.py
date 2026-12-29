from pydantic import BaseModel, Field

class AccountCreate(BaseModel):
    owner: str = Field(min_length=1, max_length=120)
    opening_balance_cents: int = Field(default=0, ge=0, le=10**12)

class AccountRead(BaseModel):
    id: str
    owner: str
    currency: str
    balance_cents: int
    model_config = {"from_attributes": True}

class TransferCreate(BaseModel):
    source_id: str
    destination_id: str
    amount_cents: int = Field(gt=0, le=10**12)

class TransferRead(BaseModel):
    id: str
    source_id: str
    destination_id: str
    amount_cents: int
    currency: str
    model_config = {"from_attributes": True}

class BankEventCreate(BaseModel):
    event_id: str = Field(min_length=1, max_length=128)
    transfer_id: str
    amount_cents: int = Field(gt=0)
    status: str
