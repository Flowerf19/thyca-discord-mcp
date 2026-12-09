"""Entry point: CLI flags, single-instance lock, then the MCP server over stdio."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

from config import Settings, detect_legacy_dotenv_secrets
from instance_lock import (
    InstanceLockBusy,
    InstanceLockError,
    acquire_service_lock,
    derive_lock_path,
)
from server import create_server

VERSION = "0.2.0"


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="thyca-discord-mcp",
        description="Thyca Vault-managed Discord MCP server (stdio).",
    )
    parser.add_argument("--version", action="version", version=f"thyca-discord-mcp {VERSION}")
    parser.add_argument("--owner-uid", type=int, dest="owner_uid")
    parser.add_argument("--guild-id", type=int, dest="guild_id")
    parser.add_argument("--default-channel-id", type=int, dest="default_channel_id")
    parser.add_argument("--target-bot-id", dest="target_bot_id")
    parser.add_argument("--thyca-base-url", dest="thyca_base_url")
    parser.add_argument("--decision-base-url", dest="decision_base_url")
    parser.add_argument("--decision-model", dest="decision_model")
    parser.add_argument(
        "--watch-channel-id",
        type=int,
        action="append",
        dest="watch_channel_ids",
    )
    parser.add_argument("--data-dir", type=Path, dest="data_dir")
    parser.add_argument("--db-path", type=Path, dest="db_path")
    parser.add_argument("--audit-path", type=Path, dest="audit_path")
    return parser


def parse_settings(argv: list[str] | None = None) -> Settings:
    """Parse non-secret CLI overrides and build Settings from environment."""
    ns = _build_parser().parse_args(argv)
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
    return Settings(**overrides)


def _acquire_startup_lock(settings: Settings):
    """Take the single-writer lock beside the SQLite store (held for life)."""
    assert settings.db_path is not None
    lock_path = derive_lock_path(settings.db_path)
    parent = lock_path.parent
    if parent.is_symlink():
        raise InstanceLockError(f"service lock parent {parent} must not be a symlink")
    if not parent.exists():
        try:
            parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        except OSError as exc:
            raise InstanceLockError(f"service lock parent {parent} create failed") from exc
    return acquire_service_lock(lock_path)


def main(argv: list[str] | None = None) -> None:
    settings = parse_settings(argv)
    legacy_keys = detect_legacy_dotenv_secrets()
    if legacy_keys:
        joined = ", ".join(legacy_keys)
        print(
            f"thyca-discord-mcp: warning: .env is no longer read at runtime; "
            f"move {joined} to Thyca Vault (bots/<bot_id>/mcp.json) and remove them from .env",
            file=sys.stderr,
        )
    try:
        lock = _acquire_startup_lock(settings)
    except InstanceLockBusy as exc:
        print(f"thyca-discord-mcp: {exc}", file=sys.stderr)
        raise SystemExit(2) from None
    except InstanceLockError as exc:
        print(f"thyca-discord-mcp: {exc}", file=sys.stderr)
        raise SystemExit(3) from None
    try:
        server = create_server(settings)
        server.run(transport="stdio")
    finally:
        lock.release()


if __name__ == "__main__":
    main()
