"""Environment-driven settings, validated once at startup."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field

ENVIRONMENTS = ("development", "test", "benchmark", "production")
ROLES = ("client", "admin")


@dataclass(frozen=True)
class ApiKey:
    key: str = field(repr=False)
    role: str
    scope: str


@dataclass(frozen=True)
class Settings:
    database_url: str = field(repr=False)
    api_keys: tuple[ApiKey, ...] = field(repr=False, default=())
    env: str = "development"
    workers: int = 1
    pool_size: int = 4
    pool_timeout_s: float = 5.0
    lock_timeout_ms: int = 3_000
    statement_timeout_ms: int = 10_000
    idle_in_transaction_timeout_ms: int = 15_000
    max_attempts: int = 5
    reconciliation_interval_s: int = 60
    settlement_grace_s: int = 3600
    failpoint_token: str = field(repr=False, default="")
    failpoint_dir: str = ""
    application_name: str = "ledgerflow-api"
    host: str = "0.0.0.0"  # noqa: S104 - runs inside a container
    port: int = 8000

    def __post_init__(self) -> None:
        if self.env not in ENVIRONMENTS:
            raise ValueError(f"LEDGERFLOW_ENV must be one of {ENVIRONMENTS}")
        if self.failpoint_token and self.env != "test":
            raise ValueError("failpoints are only allowed when LEDGERFLOW_ENV=test")


def parse_api_keys(raw: str) -> tuple[ApiKey, ...]:
    """Parse ``key:role:scope`` items separated by commas."""
    keys = []
    for item in filter(None, (part.strip() for part in raw.split(","))):
        pieces = item.split(":")
        if len(pieces) != 3 or pieces[1] not in ROLES or len(pieces[0]) < 16 or not pieces[2]:
            raise ValueError("LEDGERFLOW_API_KEYS items must be key(>=16 chars):role:scope")
        keys.append(ApiKey(*pieces))
    if len({k.key for k in keys}) != len(keys):
        raise ValueError("LEDGERFLOW_API_KEYS contains a duplicate key")
    return tuple(keys)


def load_settings(environ: Mapping[str, str] = os.environ) -> Settings:
    def integer(name: str, default: int) -> int:
        return int(environ.get(name, default))

    return Settings(
        database_url=environ["LEDGERFLOW_DATABASE_URL"],
        api_keys=parse_api_keys(environ.get("LEDGERFLOW_API_KEYS", "")),
        env=environ.get("LEDGERFLOW_ENV", "development"),
        workers=integer("LEDGERFLOW_WORKERS", 1),
        pool_size=integer("LEDGERFLOW_POOL_SIZE", 4),
        lock_timeout_ms=integer("LEDGERFLOW_LOCK_TIMEOUT_MS", 3_000),
        statement_timeout_ms=integer("LEDGERFLOW_STATEMENT_TIMEOUT_MS", 10_000),
        reconciliation_interval_s=integer("LEDGERFLOW_RECONCILIATION_INTERVAL_S", 60),
        settlement_grace_s=integer("LEDGERFLOW_SETTLEMENT_GRACE_S", 3600),
        failpoint_token=environ.get("LEDGERFLOW_FAILPOINT_TOKEN", ""),
        failpoint_dir=environ.get("LEDGERFLOW_FAILPOINT_DIR", ""),
        application_name=environ.get("LEDGERFLOW_APPLICATION_NAME", "ledgerflow-api"),
        host=environ.get("LEDGERFLOW_HOST", "0.0.0.0"),  # noqa: S104
        port=integer("LEDGERFLOW_PORT", 8000),
    )
