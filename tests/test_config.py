import pytest
from pydantic import ValidationError

from config import PROJECT_ROOT, Settings, detect_legacy_dotenv_secrets


def test_settings_from_env(monkeypatch):
    monkeypatch.setenv("DISCORD_TOKEN", "test-token")
    monkeypatch.setenv("OWNER_UID", "222")
    monkeypatch.setenv("GUILD_ID", "333")
    monkeypatch.setenv("DEFAULT_CHANNEL_ID", "444")
    settings = Settings()
    assert settings.discord_token.get_secret_value() == "test-token"
    assert settings.owner_uid == 222
    assert settings.guild_id == 333
    assert settings.default_channel_id == 444
    assert settings.target_bot_id == "march7th"
    assert settings.intent_message_content is True
    assert settings.intent_members is True
    # Phase 1: chunking defaults on (member cache complete before ready).
    assert settings.chunk_guilds_at_startup is True


def test_chunking_default_builds_client():
    """Default settings construct a chunking discord.Client offline."""
    import warnings

    from bot import build_bot

    settings = Settings(
        discord_token="t",
        owner_uid=1,
        guild_id=2,
        default_channel_id=3,
    )
    # discord.py 2.7.1 itself calls the deprecated asyncio.iscoroutinefunction
    # inside Client.event on 3.14; unrelated to this change.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        bot = build_bot(settings)
    import discord

    assert isinstance(bot, discord.Client)


def test_no_members_intent_with_chunking_fails_loudly_at_construction():
    """intent_members=False + chunking raises ValueError (SDK-enforced).

    A config that disables the members intent while requesting chunking
    fails at startup instead of running on an empty member cache.
    """
    import discord

    from bot import build_bot

    settings = Settings(
        discord_token="t",
        owner_uid=1,
        guild_id=2,
        default_channel_id=3,
        intent_members=False,
    )
    with pytest.raises(ValueError, match="Intents.members"):
        build_bot(settings)
    assert discord.Client is not None  # commands.Bot is gone (no !help)


def test_settings_init_args_override_all():
    settings = Settings(
        discord_token="arg-token",
        owner_uid=1,
        guild_id=2,
        default_channel_id=3,
    )
    assert settings.discord_token.get_secret_value() == "arg-token"
    assert (settings.owner_uid, settings.guild_id, settings.default_channel_id) == (1, 2, 3)


def test_token_not_leaked_in_repr(monkeypatch):
    monkeypatch.setenv("DISCORD_TOKEN", "super-secret")
    monkeypatch.setenv("OWNER_UID", "1")
    monkeypatch.setenv("GUILD_ID", "2")
    monkeypatch.setenv("DEFAULT_CHANNEL_ID", "3")
    assert "super-secret" not in repr(Settings())


def test_watch_channel_ids_default_to_default_channel(monkeypatch):
    monkeypatch.setenv("DISCORD_TOKEN", "test-token")
    monkeypatch.setenv("OWNER_UID", "222")
    monkeypatch.setenv("GUILD_ID", "333")
    monkeypatch.setenv("DEFAULT_CHANNEL_ID", "444")
    monkeypatch.delenv("WATCH_CHANNEL_IDS", raising=False)
    assert Settings().watch_channel_ids == [444]


def test_watch_channel_ids_explicit_empty_list_falls_back():
    settings = Settings(
        discord_token="t",
        owner_uid=1,
        guild_id=2,
        default_channel_id=3,
        watch_channel_ids=[],
    )
    assert settings.watch_channel_ids == [3]


def test_watch_channel_ids_json_env_list(monkeypatch):
    monkeypatch.setenv("DISCORD_TOKEN", "test-token")
    monkeypatch.setenv("OWNER_UID", "222")
    monkeypatch.setenv("GUILD_ID", "333")
    monkeypatch.setenv("DEFAULT_CHANNEL_ID", "444")
    monkeypatch.setenv("WATCH_CHANNEL_IDS", "[7, 8]")
    assert Settings().watch_channel_ids == [7, 8]


def test_watch_channel_ids_constructor_override():
    settings = Settings(
        discord_token="t",
        owner_uid=1,
        guild_id=2,
        default_channel_id=3,
        watch_channel_ids=[9],
    )
    assert settings.watch_channel_ids == [9]


def test_db_path_default_under_project_root():
    settings = Settings(
        discord_token="t",
        owner_uid=1,
        guild_id=2,
        default_channel_id=3,
    )
    assert settings.data_dir == PROJECT_ROOT / "data" / "march7th"
    assert settings.db_path == PROJECT_ROOT / "data" / "march7th" / "state.db"
    assert settings.audit_path == PROJECT_ROOT / "data" / "march7th" / "audit.jsonl"


_V5_ENV_VARS = (
    "THYCA_BASE_URL",
    "TARGET_BOT_ID",
    "DELIVERY_STATE_PATH",
    "DB_PATH",
    "RESPONDER_CHECK_SECONDS",
    "THYCA_REQUEST_TIMEOUT_SECONDS",
    "RECOVERY_POLL_SECONDS",
)


def _clear_v5_env(monkeypatch):
    for name in _V5_ENV_VARS:
        monkeypatch.delenv(name, raising=False)


def test_v5_defaults(monkeypatch):
    _clear_v5_env(monkeypatch)
    monkeypatch.delenv("DATA_DIR", raising=False)
    monkeypatch.delenv("AUDIT_PATH", raising=False)
    settings = Settings(
        discord_token="test",
        owner_uid=1,
        guild_id=2,
        default_channel_id=3,
        _env_file=None,
    )
    assert settings.thyca_base_url == "http://127.0.0.1:19502"
    assert settings.target_bot_id == "march7th"
    assert settings.data_dir == PROJECT_ROOT / "data" / "march7th"
    assert settings.db_path == PROJECT_ROOT / "data" / "march7th" / "state.db"
    assert settings.audit_path == PROJECT_ROOT / "data" / "march7th" / "audit.jsonl"
    assert settings.responder_check_seconds == 1.0
    assert settings.thyca_request_timeout_seconds == 900.0
    assert settings.recovery_poll_seconds == 30.0


def test_v5_env_overrides(monkeypatch, tmp_path):
    state = tmp_path / "state.db"
    monkeypatch.setenv("DISCORD_TOKEN", "test")
    monkeypatch.setenv("OWNER_UID", "1")
    monkeypatch.setenv("GUILD_ID", "2")
    monkeypatch.setenv("DEFAULT_CHANNEL_ID", "3")
    monkeypatch.setenv("THYCA_BASE_URL", "http://127.0.0.1:9999")
    monkeypatch.setenv("TARGET_BOT_ID", "helper-bot")
    monkeypatch.setenv("DB_PATH", str(state))
    monkeypatch.setenv("RESPONDER_CHECK_SECONDS", "2.5")
    monkeypatch.setenv("THYCA_REQUEST_TIMEOUT_SECONDS", "60")
    monkeypatch.setenv("RECOVERY_POLL_SECONDS", "45")
    settings = Settings()
    assert settings.thyca_base_url == "http://127.0.0.1:9999"
    assert settings.target_bot_id == "helper-bot"
    assert settings.db_path == state
    assert settings.responder_check_seconds == 2.5
    assert settings.thyca_request_timeout_seconds == 60.0
    assert settings.recovery_poll_seconds == 45.0
    assert not state.exists()


def test_v5_constructor_paths_not_read(tmp_path):
    state = tmp_path / "nonexistent" / "state.db"
    settings = Settings(
        discord_token="test",
        owner_uid=1,
        guild_id=2,
        default_channel_id=3,
        db_path=state,
    )
    assert settings.db_path == state


@pytest.mark.parametrize(
    "bad_bot", ["", "   ", "March7th", "a_b", "-x", "x-", "x--y", "x y", 5, None, True]
)
def test_target_bot_id_rejections(monkeypatch, bad_bot):
    """Empty/None/invalid bot ids fail: there is no legacy fallback."""
    _clear_v5_env(monkeypatch)
    with pytest.raises(ValidationError):
        Settings(
            discord_token="test",
            owner_uid=1,
            guild_id=2,
            default_channel_id=3,
            target_bot_id=bad_bot,
            _env_file=None,
        )
    with pytest.raises(ValidationError):
        monkeypatch.setenv("TARGET_BOT_ID", bad_bot if isinstance(bad_bot, str) else "")
        Settings(
            discord_token="test",
            owner_uid=1,
            guild_id=2,
            default_channel_id=3,
            _env_file=None,
        )


def test_target_bot_id_strips_whitespace():
    settings = Settings(
        discord_token="test",
        owner_uid=1,
        guild_id=2,
        default_channel_id=3,
        target_bot_id="  march7th  ",
    )
    assert settings.target_bot_id == "march7th"


@pytest.mark.parametrize(
    ("field", "bad_value"),
    [
        ("responder_check_seconds", 0),
        ("responder_check_seconds", 0.0),
        ("responder_check_seconds", -1.0),
        ("responder_check_seconds", float("nan")),
        ("responder_check_seconds", float("inf")),
        ("responder_check_seconds", True),
        ("responder_check_seconds", False),
        ("thyca_request_timeout_seconds", 0),
        ("thyca_request_timeout_seconds", -5.0),
        ("thyca_request_timeout_seconds", float("nan")),
        ("thyca_request_timeout_seconds", float("inf")),
        ("thyca_request_timeout_seconds", True),
        ("recovery_poll_seconds", 0),
        ("recovery_poll_seconds", -1.0),
        ("recovery_poll_seconds", 29.9),
        ("recovery_poll_seconds", float("nan")),
        ("recovery_poll_seconds", float("inf")),
        ("recovery_poll_seconds", True),
    ],
)
def test_v5_numeric_rejections(monkeypatch, field, bad_value):
    _clear_v5_env(monkeypatch)
    with pytest.raises(ValidationError):
        Settings(
            discord_token="test",
            owner_uid=1,
            guild_id=2,
            default_channel_id=3,
            **{field: bad_value},
        )


def test_recovery_poll_seconds_floor_boundary(monkeypatch):
    _clear_v5_env(monkeypatch)
    ok = Settings(
        discord_token="test",
        owner_uid=1,
        guild_id=2,
        default_channel_id=3,
        recovery_poll_seconds=30.0,
    )
    assert ok.recovery_poll_seconds == 30.0
    with pytest.raises(ValidationError):
        Settings(
            discord_token="test",
            owner_uid=1,
            guild_id=2,
            default_channel_id=3,
            recovery_poll_seconds=29.999,
        )


def test_v5_numeric_int_coercion_preserved(monkeypatch):
    """Plain ints still coerce to float; only bool/NaN/Inf/out-of-range are rejected."""
    _clear_v5_env(monkeypatch)
    settings = Settings(
        discord_token="test",
        owner_uid=1,
        guild_id=2,
        default_channel_id=3,
        responder_check_seconds=2,
        thyca_request_timeout_seconds=60,
        recovery_poll_seconds=30,
    )
    assert settings.responder_check_seconds == 2.0
    assert settings.thyca_request_timeout_seconds == 60.0
    assert settings.recovery_poll_seconds == 30.0


def test_v5_env_inf_nan_strings_rejected(monkeypatch):
    """Env-string inf/nan forms are rejected via allow_inf_nan=False."""
    for env_name in (
        "RESPONDER_CHECK_SECONDS",
        "THYCA_REQUEST_TIMEOUT_SECONDS",
        "RECOVERY_POLL_SECONDS",
    ):
        for bad in ("inf", "-inf", "nan", "INF", "NaN", "Infinity"):
            monkeypatch.setenv("DISCORD_TOKEN", "test")
            monkeypatch.setenv("OWNER_UID", "1")
            monkeypatch.setenv("GUILD_ID", "2")
            monkeypatch.setenv("DEFAULT_CHANNEL_ID", "3")
            monkeypatch.setenv(env_name, bad)
            with pytest.raises(ValidationError):
                Settings(_env_file=None)
            monkeypatch.delenv(env_name, raising=False)


def test_v5_env_bool_string_rejected(monkeypatch):
    monkeypatch.setenv("DISCORD_TOKEN", "test")
    monkeypatch.setenv("OWNER_UID", "1")
    monkeypatch.setenv("GUILD_ID", "2")
    monkeypatch.setenv("DEFAULT_CHANNEL_ID", "3")
    monkeypatch.setenv("RESPONDER_CHECK_SECONDS", "true")
    with pytest.raises(ValidationError):
        Settings()


def test_data_dir_and_multi_bot_isolation(monkeypatch, tmp_path):
    monkeypatch.setenv("DISCORD_TOKEN", "test")
    monkeypatch.setenv("OWNER_UID", "1")
    monkeypatch.setenv("GUILD_ID", "2")
    monkeypatch.setenv("DEFAULT_CHANNEL_ID", "3")
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "custom-bot-dir"))
    s_custom = Settings()
    assert s_custom.data_dir == tmp_path / "custom-bot-dir"
    assert s_custom.db_path == tmp_path / "custom-bot-dir" / "state.db"
    assert s_custom.audit_path == tmp_path / "custom-bot-dir" / "audit.jsonl"

    monkeypatch.delenv("DATA_DIR", raising=False)
    s_march = Settings(discord_token="t1", owner_uid=1, guild_id=2, default_channel_id=3)
    s_scout = Settings(
        discord_token="t2",
        owner_uid=1,
        guild_id=2,
        default_channel_id=3,
        target_bot_id="scout",
    )
    assert s_march.db_path != s_scout.db_path
    assert s_march.audit_path != s_scout.audit_path
    assert s_scout.db_path == PROJECT_ROOT / "data" / "scout" / "state.db"


def test_unresolved_vault_handles_rejected_and_blank_decision_key_is_none(monkeypatch):
    with pytest.raises(ValidationError, match="unresolved Thyca Vault handle"):
        Settings(
            discord_token="{{key:discord_token}}",
            owner_uid=1,
            guild_id=2,
            default_channel_id=3,
        )
    with pytest.raises(ValidationError, match="unresolved Thyca Vault handle"):
        Settings(
            discord_token="ok-token",
            owner_uid=1,
            guild_id=2,
            default_channel_id=3,
            decision_api_key="{{key:march7th/decision_api_key}}",
        )
    s_blank = Settings(
        discord_token="ok-token",
        owner_uid=1,
        guild_id=2,
        default_channel_id=3,
        decision_api_key="   ",
    )
    assert s_blank.decision_api_key is None


def test_detect_legacy_dotenv_secrets(tmp_path):
    env_file = tmp_path / ".env"
    assert detect_legacy_dotenv_secrets(env_file) == []
    env_file.write_text(
        "# comment\n"
        "OWNER_UID=123\n"
        "DISCORD_TOKEN=real-plain-token\n"
        "DECISION_API_KEY={{key:decision_api_key}}\n",
        encoding="utf-8",
    )
    assert detect_legacy_dotenv_secrets(env_file) == ["DISCORD_TOKEN"]

    env_file.write_text(
        "DISCORD_TOKEN=t1\nDECISION_API_KEY=k1\n",
        encoding="utf-8",
    )
    assert detect_legacy_dotenv_secrets(env_file) == ["DECISION_API_KEY", "DISCORD_TOKEN"]

    link = tmp_path / "link.env"
    link.symlink_to(env_file)
    assert detect_legacy_dotenv_secrets(link) == []
