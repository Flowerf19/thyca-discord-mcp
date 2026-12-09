"""Vault-first ``tdp mcp`` and ``tdp check`` CLI commands."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from config import (
    DEFAULT_DECISION_BASE_URL,
    DEFAULT_DECISION_MODEL,
    PROJECT_ROOT,
    Settings,
    detect_legacy_dotenv_secrets,
    normalize_decision_base_url,
)
from decision.types import DECISION_MODEL_ID_RE
from thyca.validation import ThycaPreconditionError, _normalize_base_url

DEFAULT_THYCA_BASE_URL = "http://127.0.0.1:19502"
BOT_ID_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
SERVER_NAME_RE = re.compile(r"^[A-Za-z0-9_-]+$")
KEY_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,63}$")
_UNRESOLVED_HANDLE_RE = re.compile(r"\{\{key:[^}]+\}\}")
_ID_KEYS = frozenset({"OWNER_UID", "GUILD_ID", "DEFAULT_CHANNEL_ID", "WATCH_CHANNEL_ID"})


def _mask_secret(value: str) -> str:
    if not value:
        return "not set"
    if _UNRESOLVED_HANDLE_RE.search(value):
        return "unresolved handle"
    if len(value) <= 4:
        return "set"
    return f"set (…{value[-4:]})"


def validate_bot_id(value: str) -> str:
    """Validate a Thyca bot identifier (lowercase slug)."""
    text = value.strip()
    if not BOT_ID_RE.fullmatch(text):
        raise ValueError(f"invalid bot id {value!r}: must match ^[a-z0-9]+(?:-[a-z0-9]+)*$")
    return text


def validate_server_name(value: str) -> str:
    """Validate a Thyca per-bot MCP server name."""
    text = value.strip()
    if not SERVER_NAME_RE.fullmatch(text) or "__" in text:
        raise ValueError(
            f"invalid server name {value!r}: must match ^[A-Za-z0-9_-]+$ without '__'"
        )
    return text


def validate_key_id(value: str) -> str:
    """Validate a Thyca Vault key_id slug."""
    text = value.strip()
    if not KEY_ID_RE.fullmatch(text):
        raise ValueError(f"invalid key_id {value!r}: must match ^[a-z0-9][a-z0-9_.-]{{0,63}}$")
    return text


def validate_field_value(key: str, value: str) -> str:
    """Validate and normalize one non-secret configuration value."""
    text = value.strip()
    if not text:
        raise ValueError(f"invalid {key}: empty value")
    if key in _ID_KEYS:
        if not text.isdigit() or int(text) <= 0:
            raise ValueError(
                f"invalid {key}={text!r}: must be a positive integer (Discord snowflake ID)"
            )
        return text
    if key == "TARGET_BOT_ID":
        return validate_bot_id(text)
    if key == "THYCA_BASE_URL":
        try:
            return _normalize_base_url(text)
        except ThycaPreconditionError as exc:
            raise ValueError(f"invalid {key}={text!r}: {exc}") from None
    if key == "DECISION_BASE_URL":
        try:
            return normalize_decision_base_url(text)
        except ValueError as exc:
            raise ValueError(f"invalid {key}={text!r}: {exc}") from None
    if key == "DECISION_MODEL":
        if DECISION_MODEL_ID_RE.fullmatch(text) is None:
            raise ValueError(
                f"invalid {key}={text!r}: must be a safe model id "
                f"(default {DEFAULT_DECISION_MODEL})"
            )
        return text
    return text


def build_mcp_config(
    *,
    owner_uid: str,
    guild_id: str,
    default_channel_id: str,
    bot_id: str = "march7th",
    server_name: str = "discord",
    thyca_base_url: str | None = None,
    decision_base_url: str | None = None,
    decision_model: str | None = None,
    data_dir: str | None = None,
    watch_channel_ids: list[str] | None = None,
    discord_key_id: str = "discord_token",
    decision_key_id: str = "decision_api_key",
    no_auto_reply: bool = False,
    project_root: Path | None = None,
) -> dict[str, Any]:
    """Build a Thyca ``bots/<bot_id>/mcp.json`` payload using Vault handles."""
    clean_bot = validate_bot_id(bot_id)
    clean_server = validate_server_name(server_name)
    clean_owner = validate_field_value("OWNER_UID", owner_uid)
    clean_guild = validate_field_value("GUILD_ID", guild_id)
    clean_channel = validate_field_value("DEFAULT_CHANNEL_ID", default_channel_id)
    clean_discord_key = validate_key_id(discord_key_id)
    clean_decision_key = validate_key_id(decision_key_id) if not no_auto_reply else None

    root = (project_root if project_root is not None else PROJECT_ROOT).resolve()
    args: list[str] = [
        "run",
        "--no-sync",
        "--project",
        str(root),
        "thyca-discord-mcp",
        "--target-bot-id",
        clean_bot,
        "--owner-uid",
        clean_owner,
        "--guild-id",
        clean_guild,
        "--default-channel-id",
        clean_channel,
    ]
    if thyca_base_url is not None:
        clean_thyca_url = validate_field_value("THYCA_BASE_URL", thyca_base_url)
        if clean_thyca_url != DEFAULT_THYCA_BASE_URL:
            args.extend(["--thyca-base-url", clean_thyca_url])
    if decision_base_url is not None:
        clean_dec_url = validate_field_value("DECISION_BASE_URL", decision_base_url)
        if clean_dec_url != DEFAULT_DECISION_BASE_URL:
            args.extend(["--decision-base-url", clean_dec_url])
    if decision_model is not None:
        clean_dec_model = validate_field_value("DECISION_MODEL", decision_model)
        if clean_dec_model != DEFAULT_DECISION_MODEL:
            args.extend(["--decision-model", clean_dec_model])
    if data_dir is not None:
        clean_data_dir = validate_field_value("DATA_DIR", data_dir)
        args.extend(["--data-dir", clean_data_dir])
    for raw_cid in watch_channel_ids or ():
        clean_cid = validate_field_value("WATCH_CHANNEL_ID", raw_cid)
        args.extend(["--watch-channel-id", clean_cid])

    env: dict[str, str] = {
        "PYTHONPATH": str(root / "src"),
        "DISCORD_TOKEN": f"{{{{key:{clean_discord_key}}}}}",
    }
    if clean_decision_key is not None:
        env["DECISION_API_KEY"] = f"{{{{key:{clean_decision_key}}}}}"

    return {
        "mcpServers": {
            clean_server: {
                "command": "uv",
                "args": args,
                "env": env,
            }
        }
    }


def _warn_legacy_dotenv(env_path: Path | None = None) -> None:
    legacy = detect_legacy_dotenv_secrets(env_path)
    if legacy:
        joined = ", ".join(legacy)
        print(
            f"tdp: warning: legacy plaintext secret(s) found in .env ({joined}); "
            ".env is no longer read at runtime — store keys in Thyca Vault and remove them",
            file=sys.stderr,
        )


def _prompt_required(key: str, label: str) -> str:
    while True:
        try:
            raw = input(f"{label} (required): ")
        except EOFError:
            print("\nCancelled.", file=sys.stderr)
            raise SystemExit(1) from None
        try:
            return validate_field_value(key, raw)
        except ValueError as exc:
            print(f"tdp mcp: {exc}", file=sys.stderr)


def _build_mcp_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tdp mcp",
        description="Generate per-bot Thyca mcp.json snippet using Vault {{key:...}} handles.",
    )
    parser.add_argument("--bot", default="march7th", help="Target Thyca bot id (default: march7th)")
    parser.add_argument(
        "--server-name",
        default="discord",
        help="MCP server name in bots/<bot>/mcp.json (default: discord)",
    )
    parser.add_argument("--owner-uid", dest="owner_uid", help="Owner Discord user ID")
    parser.add_argument("--guild-id", dest="guild_id", help="Discord guild (server) ID")
    parser.add_argument(
        "--default-channel-id",
        dest="default_channel_id",
        help="Default Discord text channel ID",
    )
    parser.add_argument(
        "--thyca-base-url",
        dest="thyca_base_url",
        help=f"Thyca loopback URL (default {DEFAULT_THYCA_BASE_URL})",
    )
    parser.add_argument(
        "--decision-base-url",
        dest="decision_base_url",
        help=f"Decision API URL (default {DEFAULT_DECISION_BASE_URL})",
    )
    parser.add_argument(
        "--decision-model",
        dest="decision_model",
        help=f"Decision model id (default {DEFAULT_DECISION_MODEL})",
    )
    parser.add_argument("--data-dir", dest="data_dir", help="Optional override for bot data dir")
    parser.add_argument(
        "--watch-channel-id",
        action="append",
        dest="watch_channel_ids",
        help="Extra channel ID to capture (repeatable)",
    )
    parser.add_argument(
        "--discord-key-id",
        default="discord_token",
        help="Vault key_id for DISCORD_TOKEN (default: discord_token)",
    )
    parser.add_argument(
        "--decision-key-id",
        default="decision_api_key",
        help="Vault key_id for DECISION_API_KEY (default: decision_api_key)",
    )
    parser.add_argument(
        "--no-auto-reply",
        action="store_true",
        help="Omit DECISION_API_KEY (tools + outbox mode only)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print pure JSON mcpServers config only",
    )
    return parser


def run_mcp(argv: list[str] | None = None) -> None:
    """Generate per-bot ``mcp.json`` configuration and Vault key checklist."""
    args = _build_mcp_parser().parse_args(argv)
    owner_uid = args.owner_uid
    guild_id = args.guild_id
    default_channel_id = args.default_channel_id

    if owner_uid is None or guild_id is None or default_channel_id is None:
        if not sys.stdin.isatty():
            print(
                "tdp mcp: missing required IDs (--owner-uid, --guild-id, --default-channel-id) "
                "in non-interactive mode",
                file=sys.stderr,
            )
            raise SystemExit(2)
        if owner_uid is None:
            owner_uid = _prompt_required("OWNER_UID", "Owner Discord user ID")
        if guild_id is None:
            guild_id = _prompt_required("GUILD_ID", "Guild (server) ID")
        if default_channel_id is None:
            default_channel_id = _prompt_required("DEFAULT_CHANNEL_ID", "Default channel ID")

    try:
        payload = build_mcp_config(
            owner_uid=owner_uid,
            guild_id=guild_id,
            default_channel_id=default_channel_id,
            bot_id=args.bot,
            server_name=args.server_name,
            thyca_base_url=args.thyca_base_url,
            decision_base_url=args.decision_base_url,
            decision_model=args.decision_model,
            data_dir=args.data_dir,
            watch_channel_ids=args.watch_channel_ids,
            discord_key_id=args.discord_key_id,
            decision_key_id=args.decision_key_id,
            no_auto_reply=args.no_auto_reply,
        )
    except ValueError as exc:
        print(f"tdp mcp: {exc}", file=sys.stderr)
        raise SystemExit(2) from None

    _warn_legacy_dotenv()
    rendered = json.dumps(payload, indent=2, ensure_ascii=False)
    if args.json:
        print(rendered)
        return

    bot_id = validate_bot_id(args.bot)
    server_name = validate_server_name(args.server_name)
    target = f"mcp:{server_name}"
    print(f"Thyca Per-Bot MCP setup for bot {bot_id!r} (Hồ sơ → {bot_id} → MCP riêng):")
    print(f"Target file: bots/{bot_id}/mcp.json")
    print()
    print("1. Add key(s) in Thyca Vault (Chìa khóa / Key Box):")
    print(f"   - key_id: {args.discord_key_id}   targets: [{target!r}]   (required)")
    if not args.no_auto_reply:
        print(
            f"   - key_id: {args.decision_key_id}   targets: [{target!r}]   "
            "(optional; enables auto-reply)"
        )
    else:
        print("   - Auto-reply disabled (--no-auto-reply): tools + outbox mode only")
    print()
    print("2. Paste into bots/<bot_id>/mcp.json (or WebUI MCP riêng):")
    print(rendered)


def _build_check_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tdp check",
        description="Validate runtime environment/CLI configuration without starting the server.",
    )
    parser.add_argument("--env-path", type=Path, dest="env_path")
    parser.add_argument("--owner-uid", type=int, dest="owner_uid")
    parser.add_argument("--guild-id", type=int, dest="guild_id")
    parser.add_argument("--default-channel-id", type=int, dest="default_channel_id")
    parser.add_argument("--target-bot-id", dest="target_bot_id")
    parser.add_argument("--thyca-base-url", dest="thyca_base_url")
    parser.add_argument("--decision-base-url", dest="decision_base_url")
    parser.add_argument("--decision-model", dest="decision_model")
    parser.add_argument("--data-dir", type=Path, dest="data_dir")
    parser.add_argument("--db-path", type=Path, dest="db_path")
    parser.add_argument("--audit-path", type=Path, dest="audit_path")
    parser.add_argument("--watch-channel-id", type=int, action="append", dest="watch_channel_ids")
    return parser


def run_check(argv: list[str] | None = None) -> None:
    """Validate ``os.environ`` + optional CLI overrides against ``Settings``."""
    ns = _build_check_parser().parse_args(argv)
    overrides: dict[str, Any] = {}
    for field in (
        "owner_uid",
        "guild_id",
        "default_channel_id",
        "target_bot_id",
        "thyca_base_url",
        "decision_base_url",
        "decision_model",
        "data_dir",
        "db_path",
        "audit_path",
    ):
        value = getattr(ns, field)
        if value is not None:
            overrides[field] = value
    if ns.watch_channel_ids:
        overrides["watch_channel_ids"] = list(ns.watch_channel_ids)

    _warn_legacy_dotenv(ns.env_path)

    raw_discord = os.environ.get("DISCORD_TOKEN", "")
    raw_decision = os.environ.get("DECISION_API_KEY", "")

    try:
        settings = Settings(**overrides)
    except ValidationError as exc:
        print("Configuration check failed:")
        print(f"  DISCORD_TOKEN:    {_mask_secret(raw_discord)}")
        print(f"  DECISION_API_KEY: {_mask_secret(raw_decision)}")
        for err in exc.errors():
            loc = ".".join(str(part) for part in err.get("loc", ())) or "settings"
            msg = err.get("msg", "invalid value")
            print(f"  [!] {loc}: {msg}")
        raise SystemExit(1) from None

    mode = (
        "full auto-reply"
        if settings.decision_api_key is not None
        else "tools + outbox only (auto-reply disabled)"
    )
    dec_display = (
        _mask_secret(settings.decision_api_key.get_secret_value())
        if settings.decision_api_key is not None
        else "not set"
    )
    print("Configuration OK.")
    print(f"  Mode:               {mode}")
    print(f"  TARGET_BOT_ID:      {settings.target_bot_id}")
    print(f"  OWNER_UID:          {settings.owner_uid}")
    print(f"  GUILD_ID:           {settings.guild_id}")
    print(f"  DEFAULT_CHANNEL_ID: {settings.default_channel_id}")
    print(f"  THYCA_BASE_URL:     {settings.thyca_base_url}")
    print(f"  DATA_DIR:           {settings.data_dir}")
    print(f"  DISCORD_TOKEN:      {_mask_secret(settings.discord_token.get_secret_value())}")
    print(f"  DECISION_API_KEY:   {dec_display}")


def main(argv: list[str] | None = None) -> None:
    """Entry point forwarding to ``run_mcp``."""
    run_mcp(argv)


if __name__ == "__main__":
    main()
