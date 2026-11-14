"""``tdp config``: write secrets and decision-model settings into ``.env``."""

from __future__ import annotations

import argparse
import getpass
import sys
from pathlib import Path

from config import (
    DECISION_PROVIDERS,
    DEFAULT_DECISION_MODEL,
    DEFAULT_DECISION_PROVIDER,
    PROJECT_ROOT,
)
from decision.types import DECISION_MODEL_ID_RE
from envfile import mask_secret, read_env_map, remove_env_keys, upsert_env

_ENV_PATH = PROJECT_ROOT / ".env"
# key, label, required, secret
_FIELDS = (
    ("DISCORD_TOKEN", "Discord bot token", True, True),
    ("DECISION_PROVIDER", "Decision provider", False, False),
    ("DECISION_MODEL", "Decision model", False, False),
    ("DECISION_API_KEY", "Decision API key", False, True),
    ("OWNER_UID", "Owner Discord user ID", True, False),
    ("GUILD_ID", "Guild (server) ID", True, False),
    ("DEFAULT_CHANNEL_ID", "Default channel ID", True, False),
)

_ID_KEYS = frozenset({"OWNER_UID", "GUILD_ID", "DEFAULT_CHANNEL_ID"})
_SECRET_KEYS = frozenset({"DISCORD_TOKEN", "DECISION_API_KEY"})
_KNOWN_KEYS = frozenset(key for key, *_rest in _FIELDS)
_PROVIDER_HELP = ", ".join(sorted(DECISION_PROVIDERS))


def _log(message: str) -> None:
    """User-facing diagnostic on stderr (never used for secret values)."""
    print(f"tdp config: {message}", file=sys.stderr)


def _display_value(key: str, value: str, *, secret: bool) -> str:
    """Safe value snippet for logs/checklist (secrets always masked)."""
    text = value.strip()
    if secret or key in _SECRET_KEYS:
        return mask_secret(text)
    return text


def validate_field_value(key: str, value: str) -> str:
    """Normalize and validate one field; raise ValueError on bad input."""
    text = value.strip()
    if not text:
        raise ValueError(f"invalid {key}: empty value")
    if key in _ID_KEYS:
        if not text.isdigit() or int(text) <= 0:
            raise ValueError(
                f"invalid {key}={text!r}: must be a positive integer "
                "(Discord snowflake ID)"
            )
        return text
    if key == "DECISION_PROVIDER":
        lowered = text.lower()
        if lowered not in DECISION_PROVIDERS:
            raise ValueError(
                f"invalid {key}={text!r}: must be one of: {_PROVIDER_HELP}"
            )
        return lowered
    if key == "DECISION_MODEL":
        if DECISION_MODEL_ID_RE.fullmatch(text) is None:
            raise ValueError(
                f"invalid {key}={text!r}: must be decision model id "
                f"jev-MAJOR.MINOR.PATCH (default {DEFAULT_DECISION_MODEL})"
            )
        return text
    return text


def field_problem(key: str, raw: str, *, required: bool) -> str | None:
    """Human reason a stored value is wrong, or None when OK."""
    text = raw.strip() if raw else ""
    if not text:
        return "required but not set" if required else None
    if key in _ID_KEYS or key in {"DECISION_PROVIDER", "DECISION_MODEL"}:
        try:
            validate_field_value(key, text)
        except ValueError as exc:
            return str(exc)
    return None


def _field_status(key: str, raw: str, *, secret: bool) -> tuple[bool, str, str]:
    """Return (ok, display, note) for checklist rendering."""
    text = raw.strip() if raw else ""
    if not text:
        if key == "DECISION_PROVIDER":
            return True, f"default ({DEFAULT_DECISION_PROVIDER})", "default"
        if key == "DECISION_MODEL":
            return True, f"default ({DEFAULT_DECISION_MODEL})", "default"
        return False, "not set", "missing"
    if key in _ID_KEYS or key in {"DECISION_PROVIDER", "DECISION_MODEL"}:
        try:
            validate_field_value(key, text)
        except ValueError:
            return False, text, "invalid"
    if secret:
        return True, mask_secret(text), ""
    return True, text, ""


def missing_required(values: dict[str, str]) -> list[str]:
    """Required keys that are absent, blank, or invalid."""
    missing: list[str] = []
    for key, _label, required, _secret in _FIELDS:
        if not required:
            # Optional fields still count when present-but-invalid.
            if field_problem(key, values.get(key, ""), required=False):
                missing.append(key)
            continue
        if field_problem(key, values.get(key, ""), required=True):
            missing.append(key)
    return missing


def unknown_keys(values: dict[str, str]) -> list[str]:
    """``.env`` keys that ``tdp config`` does not manage."""
    return sorted(key for key in values if key not in _KNOWN_KEYS)


def read_config_values(path: Path) -> dict[str, str]:
    """Load managed config keys from ``.env``."""
    return read_env_map(path)


def _log_bad_keys(values: dict[str, str]) -> None:
    """Emit one log line per wrong/unknown key."""
    for key, label, required, secret in _FIELDS:
        raw = values.get(key, "")
        problem = field_problem(key, raw, required=required)
        if not problem:
            continue
        if not raw.strip():
            _log(f"bad key {key} ({label}): {problem}")
        else:
            shown = _display_value(key, raw, secret=secret)
            _log(f"bad key {key} ({label}): {problem} [current={shown}]")
    for key in unknown_keys(values):
        _log(f"unknown key {key!r}: ignored by tdp config (not in known fields)")


def _print_checklist(path: Path, values: dict[str, str]) -> int:
    """Print status; return count of missing/invalid required-or-broken fields."""
    print(f"Config file: {path}")
    print()
    print("Things to configure:")
    bad = 0
    for key, label, required, secret in _FIELDS:
        ok, shown, note = _field_status(key, values.get(key, ""), secret=secret)
        if ok:
            mark = "[x]"
            suffix = "  (optional)" if note == "default" else ""
        else:
            mark = "[!]" if required or note == "invalid" else "[ ]"
            if note == "invalid":
                suffix = "  ← invalid" + (" / required" if required else "")
                bad += 1
            elif required:
                suffix = "  ← required"
                bad += 1
            else:
                suffix = "  (optional)"
        print(f"  {mark} {label:<28} {shown}{suffix}")
    extras = unknown_keys(values)
    if extras:
        print()
        print(f"Unknown keys in file: {', '.join(extras)}")
    print()
    if bad:
        print(f"{bad} value(s) still missing or invalid.")
    else:
        print("All required values are set.")
    return bad


def _exit_if_incomplete(path: Path, values: dict[str, str]) -> None:
    missing = missing_required(values)
    _print_checklist(path, values)
    sys.stdout.flush()
    _log_bad_keys(values)
    if missing:
        _log(f"Config incomplete. Missing/invalid: {', '.join(missing)}")
        raise SystemExit(1)


def _prompt_line(
    key: str, label: str, *, current: str, secret: bool, required: bool
) -> str | None:
    """Return a new value, or None to keep the current one."""
    ok, shown, note = _field_status(key, current, secret=secret)
    if note == "invalid":
        shown = f"invalid ({current.strip()})"
    if key == "DECISION_PROVIDER" and not current.strip():
        hint = f"default {DEFAULT_DECISION_PROVIDER}; one of: {_PROVIDER_HELP}"
    elif key == "DECISION_MODEL" and not current.strip():
        hint = f"default {DEFAULT_DECISION_MODEL}; decision model id jev-*"
    elif ok:
        hint = "Enter keeps current"
    elif required:
        hint = "required"
    else:
        hint = "optional"
    prompt = f"{label} [{shown}; {hint}]: "
    if secret:
        value = getpass.getpass(prompt)
    else:
        value = input(prompt)
    value = value.strip()
    if not value:
        return None
    return value


def _has_existing_config(values: dict[str, str]) -> bool:
    for key in _KNOWN_KEYS:
        if values.get(key, "").strip():
            return True
    return False


def _confirm_reset(*, force_reset: bool, force_keep: bool) -> bool:
    """Default is reset when config already exists."""
    if force_keep:
        return False
    if force_reset:
        return True
    try:
        answer = input("Existing config found. Reset all and re-enter? [Y/n]: ").strip().lower()
    except EOFError:
        print("\nCancelled.", file=sys.stderr)
        raise SystemExit(1) from None
    if answer in ("", "y", "yes"):
        return True
    if answer in ("n", "no"):
        return False
    _log(f"unrecognized answer {answer!r}; defaulting to reset")
    return True


def _interactive(
    path: Path, *, force_reset: bool = False, force_keep: bool = False
) -> tuple[dict[str, str], bool]:
    """Prompt for values. Returns (updates, reset_mode)."""
    current = read_config_values(path)
    print()
    print("tdp config")
    print("Saves to local .env (mode 0600). Secrets are not echoed.")
    print()
    _print_checklist(path, current)
    print()

    reset_mode = False
    if _has_existing_config(current):
        reset_mode = _confirm_reset(force_reset=force_reset, force_keep=force_keep)
        if reset_mode:
            _log("reset: clearing known keys, then re-entering all values")
            current = {}
            print()
            print("Fresh setup — enter every value (Enter uses defaults where noted).")
            print()
        else:
            print("Edit mode — Enter keeps the current value.")
            print()
    else:
        print("Enter a new value for each item, or press Enter to keep/skip.")
        print()

    updates: dict[str, str] = {}
    for key, label, required, secret in _FIELDS:
        existing = current.get(key, "")
        # On reset, required fields must be typed (nothing to keep).
        effective_required = required or (reset_mode and key in _ID_KEYS | {"DISCORD_TOKEN"})
        while True:
            try:
                typed = _prompt_line(
                    key,
                    label,
                    current=existing,
                    secret=secret,
                    required=effective_required,
                )
            except EOFError:
                print("\nCancelled.", file=sys.stderr)
                raise SystemExit(1) from None
            if typed is None:
                problem = field_problem(key, existing, required=effective_required)
                if problem:
                    _log(f"bad key {key}: {problem}")
                    continue
                break
            try:
                updates[key] = validate_field_value(key, typed)
            except ValueError as exc:
                shown = _display_value(key, typed, secret=secret)
                _log(f"rejected {key}={shown}: {exc}")
                continue
            break

    if reset_mode:
        # Make provider/model explicit after a full reset.
        updates.setdefault("DECISION_PROVIDER", DEFAULT_DECISION_PROVIDER)
        updates.setdefault("DECISION_MODEL", DEFAULT_DECISION_MODEL)
    return updates, reset_mode


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tdp config",
        description="Configure Discord + decision-model settings into the project .env.",
    )
    parser.add_argument(
        "--path",
        type=Path,
        default=_ENV_PATH,
        help="Env file path (default: project .env)",
    )
    parser.add_argument(
        "--show",
        action="store_true",
        help="Show checklist only (secrets masked) and exit",
    )
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Clear known keys first (default for interactive when config exists)",
    )
    parser.add_argument(
        "--keep",
        action="store_true",
        help="Interactive edit mode: keep current values unless changed",
    )
    parser.add_argument(
        "--discord-token",
        dest="discord_token",
        help="Set DISCORD_TOKEN (non-interactive)",
    )
    parser.add_argument(
        "--decision-provider",
        dest="decision_provider",
        help=f"Set DECISION_PROVIDER (one of: {_PROVIDER_HELP})",
    )
    parser.add_argument(
        "--decision-model",
        dest="decision_model",
        help=(
            "Set DECISION_MODEL (decision model id jev-MAJOR.MINOR.PATCH; "
            f"default {DEFAULT_DECISION_MODEL})"
        ),
    )
    parser.add_argument(
        "--decision-api-key",
        dest="decision_api_key",
        help="Set DECISION_API_KEY (non-interactive)",
    )
    parser.add_argument("--owner-uid", dest="owner_uid", help="Set OWNER_UID")
    parser.add_argument("--guild-id", dest="guild_id", help="Set GUILD_ID")
    parser.add_argument(
        "--default-channel-id",
        dest="default_channel_id",
        help="Set DEFAULT_CHANNEL_ID",
    )
    return parser


def _flag_updates(args: argparse.Namespace) -> dict[str, str]:
    mapping = {
        "discord_token": "DISCORD_TOKEN",
        "decision_provider": "DECISION_PROVIDER",
        "decision_model": "DECISION_MODEL",
        "decision_api_key": "DECISION_API_KEY",
        "owner_uid": "OWNER_UID",
        "guild_id": "GUILD_ID",
        "default_channel_id": "DEFAULT_CHANNEL_ID",
    }
    updates: dict[str, str] = {}
    for attr, key in mapping.items():
        value = getattr(args, attr, None)
        if value is not None:
            try:
                updates[key] = validate_field_value(key, str(value))
            except ValueError as exc:
                secret = key in _SECRET_KEYS
                shown = _display_value(key, str(value), secret=secret)
                _log(f"rejected flag for {key}={shown}: {exc}")
                raise SystemExit(2) from None
    return updates


def run_config(argv: list[str] | None = None) -> None:
    parser = _build_parser()
    args = parser.parse_args(argv)
    path = args.path.expanduser()

    if args.reset and args.keep:
        _log("use either --reset or --keep, not both")
        raise SystemExit(2)

    if args.show:
        _exit_if_incomplete(path, read_config_values(path))
        return

    flag_updates = _flag_updates(args)
    reset_mode = False
    if flag_updates:
        updates = flag_updates
        reset_mode = bool(args.reset)
    else:
        if not sys.stdin.isatty():
            print(
                "tdp config: no TTY; pass flags "
                "(e.g. --discord-token …) or run interactively.",
                file=sys.stderr,
            )
            raise SystemExit(2)
        updates, reset_mode = _interactive(
            path, force_reset=args.reset, force_keep=args.keep
        )

    if reset_mode:
        remove_env_keys(path, set(_KNOWN_KEYS))
        _log(f"reset: removed known keys from {path}")

    if updates:
        upsert_env(path, updates)
        print()
        print(f"Saved {', '.join(updates)} → {path} (0600)")
        print()
    else:
        print("Nothing to change.")
        print()

    _exit_if_incomplete(path, read_config_values(path))


def main(argv: list[str] | None = None) -> None:
    """Entry kept for tests; prefer ``tdp config``."""
    run_config(argv)


if __name__ == "__main__":
    main()
