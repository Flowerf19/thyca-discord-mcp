"""Tests for Vault-first ``tdp mcp`` and ``tdp check`` CLI commands."""

from __future__ import annotations

import json

import pytest

from configure import (
    build_mcp_config,
    run_check,
    run_mcp,
    validate_bot_id,
    validate_field_value,
    validate_key_id,
    validate_server_name,
)
from tdp import main as tdp_main


def test_tdp_bare_shows_help(capsys):
    tdp_main([])
    out = capsys.readouterr().out
    assert "tdp — Thyca Discord MCP" in out
    assert "tdp mcp" in out
    assert "tdp check" in out
    assert "tdp help" in out


def test_tdp_help(capsys):
    tdp_main(["help"])
    out = capsys.readouterr().out
    assert "tdp mcp" in out
    assert "tdp check" in out


@pytest.mark.parametrize("cmd", ["nope", "config"])
def test_tdp_unknown_or_removed_command_exits_2(cmd, capsys):
    with pytest.raises(SystemExit) as exc:
        tdp_main([cmd])
    assert exc.value.code == 2
    err = capsys.readouterr().err
    assert "unknown command" in err
    assert "mcp, check" in err


def test_validators():
    assert validate_bot_id("  march7th  ") == "march7th"
    assert validate_bot_id("helper-bot-2") == "helper-bot-2"
    with pytest.raises(ValueError, match="invalid bot id"):
        validate_bot_id("March7th")

    assert validate_server_name("discord") == "discord"
    assert validate_server_name("discord_guild-1") == "discord_guild-1"
    with pytest.raises(ValueError, match="invalid server name"):
        validate_server_name("bad__name")

    assert validate_key_id("discord_token") == "discord_token"
    assert validate_key_id("api.key-1") == "api.key-1"
    with pytest.raises(ValueError, match="invalid key_id"):
        validate_key_id("BadKey")

    assert validate_field_value("OWNER_UID", "123") == "123"
    assert validate_field_value("THYCA_BASE_URL", "http://127.0.0.1:19502/") == "http://127.0.0.1:19502"
    assert (
        validate_field_value("DECISION_BASE_URL", "https://console.nace.ai/v1/systemone")
        == "https://console.nace.ai"
    )
    assert validate_field_value("DECISION_MODEL", "drex-latest") == "drex-latest"

    with pytest.raises(ValueError, match="positive integer"):
        validate_field_value("OWNER_UID", "abc")
    with pytest.raises(ValueError, match="positive integer"):
        validate_field_value("GUILD_ID", "0")
    with pytest.raises(ValueError, match="invalid THYCA_BASE_URL"):
        validate_field_value("THYCA_BASE_URL", "https://example.com")
    with pytest.raises(ValueError, match="invalid DECISION_BASE_URL"):
        validate_field_value("DECISION_BASE_URL", "ftp://bad")
    with pytest.raises(ValueError, match="safe model id"):
        validate_field_value("DECISION_MODEL", "bad model")


def test_build_mcp_config_defaults_and_optional_flags(tmp_path):
    cfg = build_mcp_config(
        owner_uid="111",
        guild_id="222",
        default_channel_id="333",
        project_root=tmp_path,
    )
    srv = cfg["mcpServers"]["discord"]
    assert srv["command"] == "uv"
    assert srv["args"] == [
        "run",
        "--no-sync",
        "--project",
        str(tmp_path.resolve()),
        "thyca-discord-mcp",
        "--target-bot-id",
        "march7th",
        "--owner-uid",
        "111",
        "--guild-id",
        "222",
        "--default-channel-id",
        "333",
    ]
    assert srv["env"] == {
        "PYTHONPATH": str((tmp_path / "src").resolve()),
        "DISCORD_TOKEN": "{{key:discord_token}}",
        "DECISION_API_KEY": "{{key:decision_api_key}}",
    }


def test_build_mcp_config_no_auto_reply_and_custom_overrides(tmp_path):
    cfg = build_mcp_config(
        bot_id="scout",
        server_name="discord_scout",
        owner_uid="111",
        guild_id="222",
        default_channel_id="333",
        thyca_base_url="http://127.0.0.1:19999",
        decision_base_url="https://console.nace.ai/v1/systemone",
        decision_model="drex-latest",
        data_dir=str(tmp_path / "scout-data"),
        watch_channel_ids=["333", "444"],
        discord_key_id="scout_discord_tok",
        no_auto_reply=True,
        project_root=tmp_path,
    )
    srv = cfg["mcpServers"]["discord_scout"]
    assert "--thyca-base-url" in srv["args"]
    assert "http://127.0.0.1:19999" in srv["args"]
    assert "--decision-base-url" in srv["args"]
    assert "https://console.nace.ai" in srv["args"]
    assert "--decision-model" in srv["args"]
    assert "drex-latest" in srv["args"]
    assert "--data-dir" in srv["args"]
    assert "--watch-channel-id" in srv["args"]
    assert srv["env"] == {
        "PYTHONPATH": str((tmp_path / "src").resolve()),
        "DISCORD_TOKEN": "{{key:scout_discord_tok}}",
    }


def test_run_mcp_json_output_and_checklist(capsys):
    run_mcp(
        [
            "--bot",
            "march7th",
            "--owner-uid",
            "111",
            "--guild-id",
            "222",
            "--default-channel-id",
            "333",
            "--json",
        ]
    )
    parsed = json.loads(capsys.readouterr().out)
    assert "discord" in parsed["mcpServers"]
    assert parsed["mcpServers"]["discord"]["env"]["DISCORD_TOKEN"] == "{{key:discord_token}}"
    assert parsed["mcpServers"]["discord"]["env"]["DECISION_API_KEY"] == "{{key:decision_api_key}}"

    run_mcp(
        [
            "--bot",
            "scout",
            "--owner-uid",
            "111",
            "--guild-id",
            "222",
            "--default-channel-id",
            "333",
            "--no-auto-reply",
        ]
    )
    out = capsys.readouterr().out
    assert "bots/scout/mcp.json" in out
    assert "targets: ['mcp:discord']" in out
    assert "Auto-reply disabled" in out


def test_run_mcp_non_tty_missing_required_exits_2(monkeypatch, capsys):
    monkeypatch.setattr("configure.sys.stdin.isatty", lambda: False)
    with pytest.raises(SystemExit) as exc:
        run_mcp(["--bot", "march7th"])
    assert exc.value.code == 2
    assert "missing required IDs" in capsys.readouterr().err


def test_run_mcp_interactive_prompts_non_secret_ids_only(monkeypatch, capsys):
    monkeypatch.setattr("configure.sys.stdin.isatty", lambda: True)
    inputs = iter(["bad", "111", "222", "333"])
    monkeypatch.setattr("builtins.input", lambda _prompt: next(inputs))

    run_mcp(["--bot", "march7th", "--json"])
    captured = capsys.readouterr()
    assert "invalid OWNER_UID" in captured.err
    parsed = json.loads(captured.out)
    assert parsed["mcpServers"]["discord"]["args"][-4:] == [
        "--guild-id",
        "222",
        "--default-channel-id",
        "333",
    ]


def test_run_mcp_invalid_flag_exits_2(capsys):
    with pytest.raises(SystemExit) as exc:
        run_mcp(
            [
                "--bot",
                "BadBot",
                "--owner-uid",
                "1",
                "--guild-id",
                "2",
                "--default-channel-id",
                "3",
            ]
        )
    assert exc.value.code == 2
    assert "invalid bot id" in capsys.readouterr().err


def test_run_check_tools_only_and_full_mode(monkeypatch, tmp_path, capsys):
    env_file = tmp_path / ".env"
    monkeypatch.setenv("DISCORD_TOKEN", "disc-secret-1234")
    monkeypatch.delenv("DECISION_API_KEY", raising=False)

    run_check(
        [
            "--env-path",
            str(env_file),
            "--owner-uid",
            "111",
            "--guild-id",
            "222",
            "--default-channel-id",
            "333",
        ]
    )
    out = capsys.readouterr().out
    assert "Configuration OK." in out
    assert "tools + outbox only" in out
    assert "disc-secret-1234" not in out
    assert "set (…1234)" in out

    monkeypatch.setenv("DECISION_API_KEY", "dec-secret-9999")
    run_check(
        [
            "--env-path",
            str(env_file),
            "--owner-uid",
            "111",
            "--guild-id",
            "222",
            "--default-channel-id",
            "333",
        ]
    )
    out2 = capsys.readouterr().out
    assert "Configuration OK." in out2
    assert "full auto-reply" in out2
    assert "dec-secret-9999" not in out2
    assert "set (…9999)" in out2


def test_run_check_rejects_unresolved_handle_and_warns_legacy_dotenv(monkeypatch, tmp_path, capsys):
    env_file = tmp_path / ".env"
    env_file.write_text("DISCORD_TOKEN=legacy-plain-secret\n", encoding="utf-8")
    monkeypatch.setenv("DISCORD_TOKEN", "{{key:discord_token}}")
    monkeypatch.delenv("DECISION_API_KEY", raising=False)

    with pytest.raises(SystemExit) as exc:
        run_check(
            [
                "--env-path",
                str(env_file),
                "--owner-uid",
                "111",
                "--guild-id",
                "222",
                "--default-channel-id",
                "333",
            ]
        )
    assert exc.value.code == 1
    captured = capsys.readouterr()
    assert "Configuration check failed:" in captured.out
    assert "unresolved handle" in captured.out
    assert "legacy-plain-secret" not in captured.out
    assert "legacy-plain-secret" not in captured.err
    assert "DISCORD_TOKEN" in captured.err
    assert ".env is no longer read" in captured.err


def test_tdp_mcp_and_check_via_router(monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("DISCORD_TOKEN", "tok-router-5678")
    monkeypatch.delenv("DECISION_API_KEY", raising=False)
    tdp_main(
        [
            "mcp",
            "--owner-uid",
            "1",
            "--guild-id",
            "2",
            "--default-channel-id",
            "3",
            "--json",
        ]
    )
    assert "mcpServers" in capsys.readouterr().out

    tdp_main(
        [
            "check",
            "--env-path",
            str(tmp_path / ".env"),
            "--owner-uid",
            "1",
            "--guild-id",
            "2",
            "--default-channel-id",
            "3",
        ]
    )
    assert "Configuration OK." in capsys.readouterr().out
