"""Bearer API keys mapped to a role and an owner scope."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from typing import Annotated

from fastapi import Depends, Request

from ledgerflow.config import ApiKey
from ledgerflow.domain.errors import LedgerError
from ledgerflow.domain.models import Principal


class KeyRing:
    """Looks keys up by digest, so the comparison does not leak how much of a key matched."""

    def __init__(self, keys: Iterable[ApiKey]) -> None:
        self._principals = {self._digest(k.key): Principal(k.role, k.scope) for k in keys}

    @staticmethod
    def _digest(key: str) -> bytes:
        return hashlib.sha256(key.encode()).digest()

    def find(self, key: str) -> Principal | None:
        return self._principals.get(self._digest(key))


async def authenticate(request: Request) -> Principal:
    scheme, _, key = request.headers.get("authorization", "").partition(" ")
    principal = request.app.state.keys.find(key) if scheme.lower() == "bearer" else None
    if principal is None:
        raise LedgerError("unauthenticated")
    return principal  # type: ignore[no-any-return]


Caller = Annotated[Principal, Depends(authenticate)]


async def require_admin(caller: Caller) -> Principal:
    if not caller.is_admin:
        raise LedgerError("forbidden")
    return caller


Admin = Annotated[Principal, Depends(require_admin)]
