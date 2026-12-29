"""Business and service errors with stable codes and HTTP statuses."""

from __future__ import annotations

# Stored with the idempotency key: replaying the key returns the same rejection.
REJECTIONS: dict[str, tuple[int, str]] = {
    "account_not_found": (404, "Source or destination account was not found."),
    "account_closed": (422, "An account in this request is closed."),
    "insufficient_funds": (422, "The source account balance is too low."),
    "balance_limit_exceeded": (422, "The destination account would exceed its balance limit."),
    "transfer_not_found": (404, "Transfer was not found."),
    "already_reversed": (409, "This transfer has already been reversed."),
}

# Never stored: nothing about the key is decided.
REQUEST_ERRORS: dict[str, tuple[int, str]] = {
    "unauthenticated": (401, "A valid API key is required."),
    "forbidden": (403, "This API key is not allowed to do that."),
    "invalid_request": (422, "The request is not valid."),
    "not_found": (404, "Resource was not found."),
    "idempotency_key_conflict": (409, "This key was already used with a different request."),
    "temporarily_unavailable": (503, "Try again with the same Idempotency-Key."),
    "payload_too_large": (413, "The request body is too large."),
    "internal_error": (500, "Unexpected error. Retry with the same Idempotency-Key."),
}


class LedgerError(Exception):
    """An error that maps directly to a documented API response."""

    def __init__(self, code: str, *, replayed: bool = False) -> None:
        self.code = code
        self.status, self.message = (REJECTIONS | REQUEST_ERRORS)[code]
        self.replayed = replayed
        super().__init__(code)
