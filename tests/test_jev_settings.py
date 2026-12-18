"""Settings tests for decision-model routing configuration.

Covers ``decision_base_url``, ``decision_model``, ``decision_api_key``
(lazy SecretStr), and ``conversation_max_messages`` (strict 1..20), plus
the one-line lexical guard keeping ``db_path`` and ``audit_path`` distinct.
"""

import pytest
from pydantic import SecretStr, ValidationError

from config import (
    DEFAULT_DECISION_BASE_URL,
    DEFAULT_DECISION_MODEL,
    Settings,
    normalize_decision_base_url,
)

_DECISION_ENV_VARS = (
    "DECISION_BASE_URL",
    "DECISION_MODEL",
    "DECISION_API_KEY",
    "CONVERSATION_MAX_MESSAGES",
)


def _clear_decision_env(monkeypatch):
    for name in _DECISION_ENV_VARS:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv("DECISION_PROVIDER", raising=False)


def _base_kwargs():
    return dict(
        discord_token="test",
        owner_uid=1,
        guild_id=2,
        default_channel_id=3,
        _env_file=None,
    )


def test_decision_defaults(monkeypatch):
    _clear_decision_env(monkeypatch)
    settings = Settings(**_base_kwargs())
    assert settings.decision_api_key is None
    assert settings.decision_base_url == DEFAULT_DECISION_BASE_URL
    assert settings.decision_model == DEFAULT_DECISION_MODEL
    assert settings.conversation_max_messages == 20


def test_normalize_decision_base_url():
    assert normalize_decision_base_url("https://console.nace.ai") == "https://console.nace.ai"
    assert (
        normalize_decision_base_url("https://console.nace.ai/v1/systemone")
        == "https://console.nace.ai"
    )
    assert (
        normalize_decision_base_url("https://api.typesafe.ai/") == "https://api.typesafe.ai"
    )
    # Exotic / custom path: keep the full user link.
    assert (
        normalize_decision_base_url("https://console.nace.ai/v1/other")
        == "https://console.nace.ai/v1/other"
    )
    assert (
        normalize_decision_base_url("https://vendor.example/custom/decision")
        == "https://vendor.example/custom/decision"
    )
    with pytest.raises(ValueError, match="invalid decision API URL"):
        normalize_decision_base_url("ftp://console.nace.ai")
    with pytest.raises(ValueError, match="invalid decision API URL|non-empty"):
        normalize_decision_base_url("not-a-url")
    for bad in (
        "https://@console.nace.ai",
        "https://:@console.nace.ai",
        "https://user:secret_pass@console.nace.ai",
        "https://console.nace.ai?api_key=secret_q",
        "https://console.nace.ai:notaport",
        "https://console.nace.ai\n/evil",
        "https://console.nace.ai/bad path",
        "https://console.nace.ai/v1;foo=bar",
    ):
        with pytest.raises(ValueError) as exc_info:
            normalize_decision_base_url(bad)
        assert "secret_pass" not in str(exc_info.value)
        assert "secret_q" not in str(exc_info.value)


def test_db_audit_collision_rejected(monkeypatch, tmp_path):
    _clear_decision_env(monkeypatch)
    victim = tmp_path / "victim.db"
    with pytest.raises(ValidationError, match="db_path collides"):
        Settings(**_base_kwargs(), db_path=victim, audit_path=victim)


def test_db_audit_dotdot_alias_rejected(monkeypatch, tmp_path):
    _clear_decision_env(monkeypatch)
    victim = tmp_path / "victim.db"
    alias = tmp_path / "unused" / ".." / "victim.db"
    assert victim != alias
    assert not victim.exists() and not (tmp_path / "unused").exists()
    with pytest.raises(ValidationError, match="db_path collides"):
        Settings(**_base_kwargs(), db_path=victim, audit_path=alias)
    with pytest.raises(ValidationError, match="db_path collides"):
        Settings(**_base_kwargs(), db_path=alias, audit_path=victim)
    assert not victim.exists() and not (tmp_path / "unused").exists()


def test_db_audit_distinct_accepted_no_io(monkeypatch, tmp_path):
    _clear_decision_env(monkeypatch)
    db = tmp_path / "no-such-db" / "state.db"
    audit = tmp_path / "no-such-audit" / "sub" / ".." / "audit.jsonl"
    assert not (tmp_path / "no-such-db").exists()
    assert not (tmp_path / "no-such-audit").exists()
    settings = Settings(**_base_kwargs(), db_path=db, audit_path=audit)
    assert settings.db_path == db
    assert settings.audit_path == audit
    assert not db.exists() and not audit.exists()


def test_decision_key_secret_not_leaked(monkeypatch):
    monkeypatch.setenv("DISCORD_TOKEN", "test")
    monkeypatch.setenv("OWNER_UID", "1")
    monkeypatch.setenv("GUILD_ID", "2")
    monkeypatch.setenv("DEFAULT_CHANNEL_ID", "3")
    monkeypatch.setenv("DECISION_API_KEY", "decision-super-secret")
    monkeypatch.delenv("CONVERSATION_MAX_MESSAGES", raising=False)
    settings = Settings()
    assert isinstance(settings.decision_api_key, SecretStr)
    assert settings.decision_api_key.get_secret_value() == "decision-super-secret"
    assert "decision-super-secret" not in repr(settings)
    assert "decision-super-secret" not in str(settings.model_dump())


def test_decision_env_overrides(monkeypatch, tmp_path):
    monkeypatch.setenv("DISCORD_TOKEN", "test")
    monkeypatch.setenv("OWNER_UID", "1")
    monkeypatch.setenv("GUILD_ID", "2")
    monkeypatch.setenv("DEFAULT_CHANNEL_ID", "3")
    monkeypatch.setenv("DECISION_API_KEY", "env-key")
    monkeypatch.setenv("DECISION_BASE_URL", "https://console.nace.ai/v1/systemone")
    monkeypatch.setenv("DECISION_MODEL", "drex-latest")
    monkeypatch.setenv("CONVERSATION_MAX_MESSAGES", "12")
    settings = Settings()
    assert settings.decision_api_key.get_secret_value() == "env-key"
    assert settings.decision_base_url == "https://console.nace.ai"
    assert settings.decision_model == "drex-latest"
    assert settings.conversation_max_messages == 12


def test_invalid_decision_base_url_rejected(monkeypatch):
    _clear_decision_env(monkeypatch)
    with pytest.raises(ValidationError, match="invalid decision API URL|http"):
        Settings(**_base_kwargs(), decision_base_url="not-a-url")


def test_invalid_decision_model_rejected(monkeypatch):
    _clear_decision_env(monkeypatch)
    with pytest.raises(ValidationError, match="safe decision model id"):
        Settings(**_base_kwargs(), decision_model="bad model")
    with pytest.raises(ValidationError, match="safe decision model id"):
        Settings(**_base_kwargs(), decision_model="")


def test_alternate_decision_model_accepted(monkeypatch):
    _clear_decision_env(monkeypatch)
    settings = Settings(**_base_kwargs(), decision_model="jev-1.14.0")
    assert settings.decision_model == "jev-1.14.0"
    settings = Settings(**_base_kwargs(), decision_model="drex-latest")
    assert settings.decision_model == "drex-latest"


@pytest.mark.parametrize("good", [1, 20])
def test_max_messages_boundaries(monkeypatch, good):
    _clear_decision_env(monkeypatch)
    assert (
        Settings(**_base_kwargs(), conversation_max_messages=good).conversation_max_messages == good
    )


@pytest.mark.parametrize("bad", [0, 21, -1, True, False, 2.0, 2.5, None])
def test_max_messages_rejections(monkeypatch, bad):
    _clear_decision_env(monkeypatch)
    with pytest.raises(ValidationError):
        Settings(**_base_kwargs(), conversation_max_messages=bad)


def test_max_messages_env_string_coerces(monkeypatch):
    _clear_decision_env(monkeypatch)
    assert (
        Settings(**_base_kwargs(), conversation_max_messages="12").conversation_max_messages == 12
    )


def test_removed_path_kwargs_ignored_no_write(tmp_path):
    settings = Settings(
        **_base_kwargs(),
        delivery_state_path=tmp_path / "stale-delivery.json",
        jev_state_path=tmp_path / "stale-jev.json",
    )
    assert not (tmp_path / "stale-delivery.json").exists()
    assert not (tmp_path / "stale-jev.json").exists()
    assert settings.db_path is not None
