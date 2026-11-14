import stat

import pytest

from configure import (
    field_problem,
    missing_required,
    run_config,
    unknown_keys,
    validate_field_value,
)
from tdp import main as tdp_main


def test_tdp_bare_shows_help(capsys):
    tdp_main([])
    out = capsys.readouterr().out
    assert "tdp — Thyca Discord MCP" in out
    assert "tdp config" in out
    assert "tdp help" in out


def test_tdp_help(capsys):
    tdp_main(["help"])
    out = capsys.readouterr().out
    assert "tdp config" in out


def test_tdp_unknown_command(capsys):
    with pytest.raises(SystemExit) as exc:
        tdp_main(["nope"])
    assert exc.value.code == 2
    err = capsys.readouterr().err
    assert "unknown command" in err


def test_missing_required_lists_blank_and_absent():
    assert missing_required({}) == [
        "DISCORD_TOKEN",
        "OWNER_UID",
        "GUILD_ID",
        "DEFAULT_CHANNEL_ID",
    ]
    assert missing_required(
        {
            "DISCORD_TOKEN": "tok",
            "OWNER_UID": "",
            "GUILD_ID": "  ",
            "DEFAULT_CHANNEL_ID": "3",
            "DECISION_API_KEY": "",
        }
    ) == ["OWNER_UID", "GUILD_ID"]


def test_missing_required_treats_invalid_ids_and_decision_fields():
    assert "OWNER_UID" in missing_required({"OWNER_UID": "abc", "GUILD_ID": "0"})
    assert "GUILD_ID" in missing_required({"GUILD_ID": "-1"})
    assert "DECISION_PROVIDER" in missing_required({"DECISION_PROVIDER": "openai"})
    assert "DECISION_MODEL" in missing_required({"DECISION_MODEL": "gpt-4"})
    assert "DECISION_MODEL" not in missing_required({"DECISION_MODEL": "jev-2.0.0"})


def test_validate_field_value_ids_and_decision():
    assert validate_field_value("OWNER_UID", "123") == "123"
    assert validate_field_value("DECISION_PROVIDER", "TypeSafe") == "typesafe"
    assert validate_field_value("DECISION_MODEL", "jev-1.13.0") == "jev-1.13.0"
    assert validate_field_value("DECISION_MODEL", "jev-1.14.0") == "jev-1.14.0"
    with pytest.raises(ValueError, match="positive integer"):
        validate_field_value("OWNER_UID", "nope")
    with pytest.raises(ValueError, match="positive integer"):
        validate_field_value("GUILD_ID", "0")
    with pytest.raises(ValueError, match="empty value"):
        validate_field_value("DISCORD_TOKEN", "  ")
    with pytest.raises(ValueError, match="one of"):
        validate_field_value("DECISION_PROVIDER", "openai")
    with pytest.raises(ValueError, match="jev-MAJOR.MINOR.PATCH"):
        validate_field_value("DECISION_MODEL", "other")
    with pytest.raises(ValueError, match="jev-MAJOR.MINOR.PATCH"):
        validate_field_value("DECISION_MODEL", "jev-latest")


def test_field_problem_reasons():
    assert field_problem("OWNER_UID", "", required=True) == "required but not set"
    assert field_problem("DECISION_API_KEY", "", required=False) is None
    problem = field_problem("OWNER_UID", "abc", required=True)
    assert problem is not None
    assert "invalid OWNER_UID" in problem
    assert field_problem("OWNER_UID", "42", required=True) is None


def test_unknown_keys():
    assert unknown_keys({"DISCORD_TOKEN": "t", "FOO": "1", "BAR": "2"}) == ["BAR", "FOO"]



def test_config_show_missing_exits_1(tmp_path, capsys):
    path = tmp_path / ".env"
    with pytest.raises(SystemExit) as exc:
        run_config(["--path", str(path), "--show"])
    assert exc.value.code == 1
    out = capsys.readouterr().out
    assert "Things to configure:" in out
    assert "Discord bot token" in out
    assert "Decision provider" in out
    assert "Decision model" in out
    assert "Decision API key" in out
    assert "not set" in out
    assert "← required" in out
    assert "still missing or invalid" in out


def test_config_show_complete_exits_0(tmp_path, capsys):
    path = tmp_path / ".env"
    path.write_text(
        "DISCORD_TOKEN=tok\nOWNER_UID=1\nGUILD_ID=2\nDEFAULT_CHANNEL_ID=3\n"
        "DECISION_PROVIDER=typesafe\nDECISION_MODEL=jev-1.13.0\n"
        "DECISION_API_KEY=k\n",
        encoding="utf-8",
    )
    run_config(["--path", str(path), "--show"])
    out = capsys.readouterr().out
    assert "All required values are set." in out
    assert "Decision provider" in out
    assert "typesafe" in out
    assert "jev-1.13.0" in out


def test_config_show_blank_and_invalid_count_as_missing(tmp_path, capsys):
    path = tmp_path / ".env"
    path.write_text(
        "DISCORD_TOKEN=\nOWNER_UID=abc\nGUILD_ID=2\nDEFAULT_CHANNEL_ID=3\n"
        "DECISION_PROVIDER=openai\n",
        encoding="utf-8",
    )
    with pytest.raises(SystemExit) as exc:
        run_config(["--path", str(path), "--show"])
    assert exc.value.code == 1
    captured = capsys.readouterr()
    assert "invalid" in captured.out.lower() or "not set" in captured.out
    assert "still missing or invalid" in captured.out
    assert "bad key DISCORD_TOKEN" in captured.err
    assert "required but not set" in captured.err
    assert "bad key OWNER_UID" in captured.err
    assert "bad key DECISION_PROVIDER" in captured.err


def test_config_show_logs_unknown_keys(tmp_path, capsys):
    path = tmp_path / ".env"
    path.write_text(
        "DISCORD_TOKEN=tok\nOWNER_UID=1\nGUILD_ID=2\nDEFAULT_CHANNEL_ID=3\n"
        "WEIRD_KEY=1\n",
        encoding="utf-8",
    )
    run_config(["--path", str(path), "--show"])
    captured = capsys.readouterr()
    assert "Unknown keys in file: WEIRD_KEY" in captured.out
    assert "unknown key 'WEIRD_KEY'" in captured.err



def test_config_partial_flags_save_but_exit_incomplete(tmp_path, capsys):
    path = tmp_path / ".env"
    with pytest.raises(SystemExit) as exc:
        run_config(["--path", str(path), "--discord-token", "tok-only"])
    assert exc.value.code == 1
    assert path.read_text(encoding="utf-8") == "DISCORD_TOKEN=tok-only\n"
    captured = capsys.readouterr()
    assert "Config incomplete. Missing/invalid:" in captured.err
    assert "OWNER_UID" in captured.err
    assert "GUILD_ID" in captured.err
    assert "DEFAULT_CHANNEL_ID" in captured.err
    assert "bad key OWNER_UID" in captured.err
    assert "still missing or invalid" in captured.out


def test_config_flags_write_complete(tmp_path, capsys):
    path = tmp_path / ".env"
    run_config(
        [
            "--path",
            str(path),
            "--discord-token",
            "tok-value",
            "--owner-uid",
            "111",
            "--guild-id",
            "222",
            "--default-channel-id",
            "333",
            "--decision-provider",
            "typesafe",
            "--decision-model",
            "jev-1.14.0",
            "--decision-api-key",
            "jev-key",
        ]
    )
    text = path.read_text(encoding="utf-8")
    assert "DISCORD_TOKEN=tok-value\n" in text
    assert "DECISION_PROVIDER=typesafe\n" in text
    assert "DECISION_MODEL=jev-1.14.0\n" in text
    assert "DECISION_API_KEY=jev-key\n" in text
    assert "OWNER_UID=111\n" in text
    assert "GUILD_ID=222\n" in text
    assert "DEFAULT_CHANNEL_ID=333\n" in text
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    out = capsys.readouterr().out
    assert "tok-value" not in out
    assert "jev-key" not in out
    assert "set (…alue)" in out
    assert "[x]" in out
    assert "All required values are set." in out



def test_config_rejects_invalid_id_flag(tmp_path, capsys):
    path = tmp_path / ".env"
    with pytest.raises(SystemExit) as exc:
        run_config(["--path", str(path), "--owner-uid", "abc"])
    assert exc.value.code == 2
    assert not path.exists()
    err = capsys.readouterr().err
    assert "rejected flag for OWNER_UID=abc" in err
    assert "positive integer" in err


def test_config_rejects_invalid_provider_flag(tmp_path, capsys):
    with pytest.raises(SystemExit) as exc:
        run_config(["--path", str(tmp_path / ".env"), "--decision-provider", "openai"])
    assert exc.value.code == 2
    err = capsys.readouterr().err
    assert "rejected flag for DECISION_PROVIDER=openai" in err


def test_config_empty_flag_rejected(tmp_path, capsys):
    with pytest.raises(SystemExit) as exc:
        run_config(["--path", str(tmp_path / ".env"), "--discord-token", "  "])
    assert exc.value.code == 2
    err = capsys.readouterr().err
    assert "rejected flag for DISCORD_TOKEN=" in err
    assert "empty value" in err


def test_config_optional_only_update_still_incomplete(tmp_path, capsys):
    path = tmp_path / ".env"
    path.write_text("DISCORD_TOKEN=tok\n", encoding="utf-8")
    with pytest.raises(SystemExit) as exc:
        run_config(["--path", str(path), "--decision-api-key", "k"])
    assert exc.value.code == 1
    assert "DECISION_API_KEY=k\n" in path.read_text(encoding="utf-8")
    captured = capsys.readouterr()
    assert "Config incomplete. Missing/invalid:" in captured.err
    assert "bad key OWNER_UID" in captured.err


def test_interactive_reprompts_missing_required_then_saves(tmp_path, capsys, monkeypatch):
    path = tmp_path / ".env"
    monkeypatch.setattr("configure.sys.stdin.isatty", lambda: True)
    # fresh file: no reset prompt. getpass token/api; input provider/model/owner…
    secrets = iter(["tok-secret", ""])
    texts = iter(["", "", "", "11", "22", "33"])
    monkeypatch.setattr("configure.getpass.getpass", lambda _p: next(secrets))
    monkeypatch.setattr("builtins.input", lambda _p: next(texts))

    run_config(["--path", str(path)])
    text = path.read_text(encoding="utf-8")
    assert "DISCORD_TOKEN=tok-secret\n" in text
    assert "OWNER_UID=11\n" in text
    assert "GUILD_ID=22\n" in text
    assert "DEFAULT_CHANNEL_ID=33\n" in text
    err = capsys.readouterr().err
    assert "bad key OWNER_UID: required but not set" in err


def test_interactive_rejects_invalid_id_then_accepts(tmp_path, capsys, monkeypatch):
    path = tmp_path / ".env"
    monkeypatch.setattr("configure.sys.stdin.isatty", lambda: True)
    secrets = iter(["tok-secret", ""])
    texts = iter(["", "", "abc", "11", "22", "33"])
    monkeypatch.setattr("configure.getpass.getpass", lambda _p: next(secrets))
    monkeypatch.setattr("builtins.input", lambda _p: next(texts))

    run_config(["--path", str(path)])
    assert "OWNER_UID=11\n" in path.read_text(encoding="utf-8")
    err = capsys.readouterr().err
    assert "rejected OWNER_UID=abc" in err
    assert "positive integer" in err


def test_interactive_reset_default_rewrites_model(tmp_path, capsys, monkeypatch):
    path = tmp_path / ".env"
    path.write_text(
        "DISCORD_TOKEN=old-tok\nOWNER_UID=1\nGUILD_ID=2\nDEFAULT_CHANNEL_ID=3\n"
        "DECISION_PROVIDER=typesafe\nDECISION_MODEL=jev-1.13.0\n"
        "DECISION_API_KEY=old-key\nEXTRA=keep-me\n",
        encoding="utf-8",
    )
    monkeypatch.setattr("configure.sys.stdin.isatty", lambda: True)
    # input: reset Y (""), provider skip, model jev-1.14.0, owner/guild/channel
    secrets = iter(["new-tok", "new-key"])
    texts = iter(["", "", "jev-1.14.0", "9", "8", "7"])
    monkeypatch.setattr("configure.getpass.getpass", lambda _p: next(secrets))
    monkeypatch.setattr("builtins.input", lambda _p: next(texts))

    run_config(["--path", str(path)])
    text = path.read_text(encoding="utf-8")
    assert "DISCORD_TOKEN=new-tok\n" in text
    assert "DECISION_MODEL=jev-1.14.0\n" in text
    assert "DECISION_PROVIDER=typesafe\n" in text
    assert "DECISION_API_KEY=new-key\n" in text
    assert "OWNER_UID=9\n" in text
    assert "old-tok" not in text
    assert "old-key" not in text
    assert "EXTRA=keep-me" in text
    err = capsys.readouterr().err
    assert "reset: clearing known keys" in err


def test_interactive_keep_preserves_unless_changed(tmp_path, monkeypatch):
    path = tmp_path / ".env"
    path.write_text(
        "DISCORD_TOKEN=tok\nOWNER_UID=1\nGUILD_ID=2\nDEFAULT_CHANNEL_ID=3\n"
        "DECISION_MODEL=jev-1.13.0\n",
        encoding="utf-8",
    )
    monkeypatch.setattr("configure.sys.stdin.isatty", lambda: True)
    # --keep: no reset prompt. Change only model; Enter keeps the rest.
    secrets = iter(["", ""])  # keep token + api key
    texts = iter(["", "jev-2.0.0", "", "", ""])  # provider, model, owner, guild, channel
    monkeypatch.setattr("configure.getpass.getpass", lambda _p: next(secrets))
    monkeypatch.setattr("builtins.input", lambda _p: next(texts))

    run_config(["--path", str(path), "--keep"])
    text = path.read_text(encoding="utf-8")
    assert "DISCORD_TOKEN=tok\n" in text
    assert "DECISION_MODEL=jev-2.0.0\n" in text
    assert "OWNER_UID=1\n" in text


def test_flag_reset_clears_then_writes(tmp_path, capsys):
    path = tmp_path / ".env"
    path.write_text(
        "DISCORD_TOKEN=old\nOWNER_UID=1\nGUILD_ID=2\nDEFAULT_CHANNEL_ID=3\n"
        "DECISION_MODEL=jev-1.13.0\nDECISION_API_KEY=old\n",
        encoding="utf-8",
    )
    with pytest.raises(SystemExit) as exc:
        run_config(
            [
                "--path",
                str(path),
                "--reset",
                "--discord-token",
                "only-token",
            ]
        )
    assert exc.value.code == 1
    text = path.read_text(encoding="utf-8")
    assert text == "DISCORD_TOKEN=only-token\n"
    assert "OWNER_UID" not in text
    assert "DECISION_MODEL" not in text
    err = capsys.readouterr().err
    assert "reset: removed known keys" in err


def test_config_non_tty_without_flags_exits(tmp_path, monkeypatch):
    monkeypatch.setattr("configure.sys.stdin.isatty", lambda: False)
    with pytest.raises(SystemExit) as exc:
        run_config(["--path", str(tmp_path / ".env")])
    assert exc.value.code == 2


def test_tdp_config_show_via_router(tmp_path, capsys):
    path = tmp_path / ".env"
    with pytest.raises(SystemExit) as exc:
        tdp_main(["config", "--path", str(path), "--show"])
    assert exc.value.code == 1
    out = capsys.readouterr().out
    assert "Things to configure:" in out
    assert "Decision model" in out
