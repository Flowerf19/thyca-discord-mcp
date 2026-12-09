"""User-facing CLI: ``tdp``, ``tdp help``, ``tdp mcp``, ``tdp check``."""

from __future__ import annotations

import sys

_USAGE = """\
tdp — Thyca Discord MCP (Vault-managed)

Usage:
  tdp             Show this help
  tdp help        Show this help
  tdp mcp         Generate per-bot bots/<bot_id>/mcp.json snippet using
                  Thyca Vault {{key:...}} handles (never writes secrets)
  tdp check       Validate environment variables & CLI overrides

Examples:
  tdp mcp --bot march7th --owner-uid 1 --guild-id 2 --default-channel-id 3
  tdp mcp --bot march7th --owner-uid 1 --guild-id 2 --default-channel-id 3 --json
  tdp mcp --bot scout --no-auto-reply --owner-uid 1 --guild-id 2 --default-channel-id 3
  tdp check
"""


def _print_help() -> None:
    print(_USAGE, end="")


def main(argv: list[str] | None = None) -> None:
    args = list(sys.argv[1:] if argv is None else argv)

    if not args or args[0] in {"help", "-h", "--help"}:
        _print_help()
        return

    command = args[0]
    rest = args[1:]

    if command == "mcp":
        from configure import run_mcp

        run_mcp(rest)
        return

    if command == "check":
        from configure import run_check

        run_check(rest)
        return

    print(
        f"tdp: unknown command {command!r} (available commands: mcp, check, help)",
        file=sys.stderr,
    )
    print(file=sys.stderr)
    _print_help()
    raise SystemExit(2)


if __name__ == "__main__":
    main()
