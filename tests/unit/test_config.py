import pytest

from ledgerflow.config import Settings, load_settings, parse_api_keys

URL = "postgresql+psycopg://u:secret@h/db"


def test_parses_keys_and_defaults() -> None:
    settings = load_settings(
        {
            "LEDGERFLOW_DATABASE_URL": URL,
            "LEDGERFLOW_API_KEYS": "a" * 16 + ":client:alice, " + "b" * 16 + ":admin:ops",
        }
    )
    assert [(k.role, k.scope) for k in settings.api_keys] == [("client", "alice"), ("admin", "ops")]
    assert settings.env == "development"


@pytest.mark.parametrize(
    "raw",
    [
        "short:client:a",
        "a" * 16 + ":root:a",
        "a" * 16 + ":client:",
        "a" * 16,
        "a" * 16 + ":client:x," + "a" * 16 + ":admin:y",
    ],
)
def test_rejects_malformed_keys(raw: str) -> None:
    with pytest.raises(ValueError):
        parse_api_keys(raw)


def test_unknown_environment_is_rejected() -> None:
    with pytest.raises(ValueError):
        Settings(database_url=URL, env="staging")


def test_repr_hides_secrets() -> None:
    settings = Settings(database_url=URL, api_keys=parse_api_keys("k" * 16 + ":client:a"))
    assert "secret" not in repr(settings) and "k" * 16 not in repr(settings)
