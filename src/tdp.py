"""User-facing CLI: ``tdp``, ``tdp help``, ``tdp config``."""

from __future__ import annotations

import sys

_USAGE = """\
tdp — Thyca Discord MCP

Usage:
  tdp             Show this help
  tdp help        Show this help
  tdp config      Configure Discord + decision model (saves to .env)
                  Re-run defaults to reset all values and re-enter
  tdp config --keep
                  Edit existing values (Enter keeps current)
  tdp config --show
                  Show current values only (secrets masked)
  tdp config --decision-model jev-1.14.0
                  Change decision model id (format jev-MAJOR.MINOR.PATCH)

Examples:
  tdp config
  tdp config --keep
  tdp config --discord-token '…' --owner-uid 1 --guild-id 2 --default-channel-id 3
  tdp config --decision-model jev-1.14.0 --decision-api-key '…'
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

    if command == "config":
        from configure import run_config

        run_config(rest)
        return

    print(f"tdp: unknown command {command!r}", file=sys.stderr)
    print(file=sys.stderr)
    _print_help()
    raise SystemExit(2)


if __name__ == "__main__":
    main()
