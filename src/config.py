"""Typed settings for thyca-discord-mcp.

Precedence (highest first): constructor/CLI args, then environment variables
injected by the parent MCP host (e.g. Thyca Vault). Project ``.env`` files are
never read at runtime.
"""

import ipaddress
import os
import re
import urllib.parse
from pathlib import Path

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from decision.types import DECISION_BASE_URL, DECISION_MODEL, DECISION_MODEL_ID_RE


def _discover_project_root() -> Path:
    """Locate the repo root even when modules are copied into site-packages.

    Editable/force-include installs put ``config.py`` under
    ``.venv/.../site-packages/``, so ``Path(__file__).parent.parent`` is
    *not* the project. Prefer ``<root>/src/config.py``, then walk from
    this file and ``cwd`` for ``pyproject.toml`` named thyca-discord-mcp.
    """
    here = Path(__file__).resolve()
    if here.parent.name == "src":
        candidate = here.parent.parent
        if (candidate / "pyproject.toml").is_file():
            return candidate

    starts = (here.parent, Path.cwd().resolve())
    seen: set[Path] = set()
    for start in starts:
        for path in (start, *start.parents):
            if path in seen:
                continue
            seen.add(path)
            pyproject = path / "pyproject.toml"
            if not pyproject.is_file():
                continue
            try:
                text = pyproject.read_text(encoding="utf-8")
            except OSError:
                continue
            if 'name = "thyca-discord-mcp"' in text or "name = 'thyca-discord-mcp'" in text:
                return path
    raise RuntimeError(
        "cannot locate thyca-discord-mcp project root; run from the repo "
        "or use PYTHONPATH=src"
    )


PROJECT_ROOT = _discover_project_root()

DEFAULT_DECISION_BASE_URL = DECISION_BASE_URL
DEFAULT_DECISION_MODEL = DECISION_MODEL
LEGACY_SECRET_ENV_KEYS = ("DISCORD_TOKEN", "DECISION_API_KEY")
_UNRESOLVED_HANDLE_RE = re.compile(r"\{\{key:[^}]+\}\}")


def contains_unresolved_vault_handle(value: str) -> bool:
    """Return True when ``value`` contains an unresolved Thyca Vault handle."""
    return bool(_UNRESOLVED_HANDLE_RE.search(value))


def is_loopback_url(value: str) -> bool:
    """Return True when ``value`` targets a loopback hostname."""
    hostname = (urllib.parse.urlparse(value).hostname or "").lower()
    if hostname in ("127.0.0.1", "localhost"):
        return True
    try:
        return ipaddress.ip_address(hostname).is_loopback
    except ValueError:
        return False


def normalize_decision_base_url(value: str) -> str:
    """Normalize a user-supplied decision API URL.

    - Origin only (``https://host``) → kept as the SDK base (SDK adds
      ``/v1/systemone``).
    - Full System One endpoint (``…/v1/systemone``) → strip back to origin
      so the SDK does not double the path.
    - Any other path (exotic / custom provider) → keep the link exactly as
      the user sent (trailing slash dropped). Invalid URLs raise a clear error
      without echoing the raw input.
    """
    text = value.strip()
    if not text:
        raise ValueError("must be a non-empty http(s) URL")
    if any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in text):
        raise ValueError(
            "invalid decision API URL: must not contain whitespace or control characters"
        )
    parsed = urllib.parse.urlparse(text)
    if parsed.scheme not in ("https", "http") or not parsed.netloc:
        raise ValueError(
            "invalid decision API URL: must be http(s) with a host "
            "(e.g. https://console.nace.ai or https://console.nace.ai/v1/systemone)"
        )
    if "@" in parsed.netloc or parsed.username is not None or parsed.password is not None:
        raise ValueError("invalid decision API URL: must not include userinfo")
    if parsed.params or parsed.query or parsed.fragment:
        raise ValueError(
            "invalid decision API URL: must not include params, query, or fragment"
        )
    hostname = parsed.hostname
    if not hostname:
        raise ValueError("invalid decision API URL: must include a valid host")
    try:
        port = parsed.port
    except ValueError:
        raise ValueError("invalid decision API URL: invalid port") from None
    if port is not None and not 1 <= port <= 65535:
        raise ValueError("invalid decision API URL: invalid port")
    origin = f"{parsed.scheme}://{parsed.netloc}"
    path = (parsed.path or "").rstrip("/")
    if path in ("", "/v1/systemone"):
        return origin
    return f"{origin}{path}"


def detect_legacy_dotenv_secrets(env_path: Path | None = None) -> list[str]:
    """Return sorted legacy plaintext secret key names present in ``.env``, if any."""
    path = env_path if env_path is not None else (PROJECT_ROOT / ".env")
    try:
        if path.is_symlink() or not path.is_file():
            return []
        raw_text = path.read_text(encoding="utf-8")
    except OSError:
        return []
    found: set[str] = set()
    for raw_line in raw_text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        if key not in LEGACY_SECRET_ENV_KEYS:
            continue
        cleaned = value.strip()
        if cleaned and not _UNRESOLVED_HANDLE_RE.search(cleaned):
            found.add(key)
    return sorted(found)


def _lexical_path_key(path: Path) -> str:
    """Pure lexical identity for collision checks (no filesystem access).

    ``os.path.abspath`` + ``os.path.normpath`` only: collapses ``.``/``..``
    and maps relative paths against the cwd without touching the filesystem
    (no ``Path.resolve()``/``samefile()``, no existence reads). Compares
    canonical lexical identities; chosen values are never rewritten.
    """
    return os.path.normpath(os.path.abspath(os.fspath(path)))


class Settings(BaseSettings):
    """Runtime configuration. IDs are ints; the token stays a SecretStr."""

    model_config = SettingsConfigDict(env_file=None, extra="ignore")

    discord_token: SecretStr = Field(description="Discord bot token. Never log or echo.")
    owner_uid: int = Field(description="Discord user ID of the owner.")
    guild_id: int = Field(description="Guild (server) ID the bot is scoped to.")
    default_channel_id: int = Field(description="Channel used when a tool omits channel_id.")
    target_bot_id: str = Field(
        default="march7th",
        description="Target bot whose fixed DM session receives auto-reply turns. "
        "Required-effective: empty or invalid values fail Settings construction.",
    )
    data_dir: Path | None = Field(
        default=None,
        description="Per-bot state directory (default: <project>/data/<target_bot_id>).",
    )
    audit_path: Path | None = Field(default=None)
    db_path: Path | None = Field(
        default=None,
        description="SQLite store (default: <data_dir>/state.db).",
    )
    watch_channel_ids: list[int] = Field(
        default_factory=list,
        description="Channels captured into the outbox. Empty means [default_channel_id].",
    )
    intent_message_content: bool = True
    intent_members: bool = True
    chunk_guilds_at_startup: bool = True
    thyca_base_url: str = Field(
        default="http://127.0.0.1:19502",
        description="Thyca agent HTTP base URL (loopback). Validated by the native client.",
    )
    responder_check_seconds: float = Field(
        default=1.0,
        gt=0,
        allow_inf_nan=False,
        description="Operational poll tick for the responder loop. Must be finite and > 0.",
    )
    thyca_request_timeout_seconds: float = Field(
        default=900.0,
        gt=0,
        allow_inf_nan=False,
        description="Technical upper bound for one Thyca agent request. Must be finite and > 0.",
    )
    recovery_poll_seconds: float = Field(
        default=30.0,
        ge=30,
        allow_inf_nan=False,
        description="Native recovery poll interval floor. Must be finite and >= 30.",
    )
    decision_base_url: str = Field(
        default=DEFAULT_DECISION_BASE_URL,
        description="Decision API URL. Origin or …/v1/systemone both work; "
        "other paths are kept as given. "
        f"Default {DEFAULT_DECISION_BASE_URL}.",
    )
    decision_model: str = Field(
        default=DEFAULT_DECISION_MODEL,
        description="Decision model id (provider-specific). "
        f"Default {DEFAULT_DECISION_MODEL}.",
    )
    decision_api_key: SecretStr | None = Field(
        default=None,
        description="Decision-model API key for paid classification. Lazy: only read when "
        "the responder builds its real decision adapter. Never log or echo.",
    )
    conversation_max_messages: int = Field(
        default=20,
        ge=1,
        le=20,
        description="Canonical context window: whole recent messages, 1..20 "
        "(source + exact parent + recents, same approved channel). Env "
        "strings with clean ints coerce; bools/floats are rejected.",
    )

    @field_validator("discord_token", mode="before")
    @classmethod
    def _validate_discord_token(cls, value: object) -> object:
        if isinstance(value, SecretStr):
            text = value.get_secret_value()
        elif isinstance(value, str):
            text = value
        else:
            return value
        if not text.strip():
            raise ValueError("DISCORD_TOKEN must not be empty")
        if _UNRESOLVED_HANDLE_RE.search(text):
            raise ValueError(
                "DISCORD_TOKEN contains an unresolved Thyca Vault handle; configure this "
                "server in per-bot bots/<bot_id>/mcp.json (not global config.json) and "
                "unlock the Thyca Vault"
            )
        return value

    @field_validator("decision_api_key", mode="before")
    @classmethod
    def _validate_decision_api_key(cls, value: object) -> object:
        if value is None:
            return None
        if isinstance(value, SecretStr):
            text = value.get_secret_value()
        elif isinstance(value, str):
            text = value
        else:
            return value
        if not text.strip():
            return None
        if _UNRESOLVED_HANDLE_RE.search(text):
            raise ValueError(
                "DECISION_API_KEY contains an unresolved Thyca Vault handle; configure this "
                "server in per-bot bots/<bot_id>/mcp.json (not global config.json) and "
                "unlock the Thyca Vault"
            )
        return value

    @field_validator("data_dir", "db_path", "audit_path", mode="before")
    @classmethod
    def _blank_path_to_none(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator(
        "responder_check_seconds",
        "thyca_request_timeout_seconds",
        "recovery_poll_seconds",
        mode="before",
    )
    @classmethod
    def _reject_bool_numeric(cls, value: object) -> object:
        """Reject bools: pydantic lax mode would coerce True -> 1.0, hiding config errors."""
        if isinstance(value, bool):
            raise ValueError("must be a number, not a bool")
        return value

    @field_validator("conversation_max_messages", mode="before")
    @classmethod
    def _reject_bool_float_max(cls, value: object) -> object:
        """Reject bools/floats before lax int coercion (env strings coerce)."""
        if isinstance(value, bool) or isinstance(value, float):
            raise ValueError("must be an int 1..20, not a bool or float")
        return value

    @field_validator("target_bot_id", mode="before")
    @classmethod
    def _validate_target_bot_id(cls, value: object) -> object:
        """Require an explicit target bot: empty/None is now an error.

        Non-string values are invalid; surrounding whitespace is stripped;
        an empty result fails (there is no legacy fallback). Anything else
        must match the serve bot-id grammar (same shape the native routes
        enforce)."""
        if not isinstance(value, str):
            raise ValueError("must be a bot id string")
        stripped = value.strip()
        if not stripped:
            raise ValueError("must be a non-empty bot id")
        if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", stripped):
            raise ValueError("must match the bot id grammar")
        return stripped

    @field_validator("decision_base_url", mode="before")
    @classmethod
    def _validate_decision_base_url(cls, value: object) -> object:
        if not isinstance(value, str):
            raise ValueError("must be a URL string")
        return normalize_decision_base_url(value)

    @field_validator("decision_model", mode="before")
    @classmethod
    def _validate_decision_model(cls, value: object) -> object:
        if not isinstance(value, str):
            raise ValueError("must be a model id string")
        stripped = value.strip()
        if DECISION_MODEL_ID_RE.fullmatch(stripped) is None:
            raise ValueError(
                "must be a safe decision model id "
                f"(e.g. {DEFAULT_DECISION_MODEL} or drex-latest)"
            )
        return stripped

    @model_validator(mode="after")
    def _default_watch_channels(self) -> "Settings":
        """Empty/missing watch list falls back to the default channel."""
        if not self.watch_channel_ids:
            self.watch_channel_ids = [self.default_channel_id]
        return self

    @model_validator(mode="after")
    def _resolve_data_paths(self) -> "Settings":
        base_dir = (
            self.data_dir
            if self.data_dir is not None
            else (PROJECT_ROOT / "data" / self.target_bot_id)
        )
        if self.data_dir is None:
            self.data_dir = base_dir
        if self.db_path is None:
            self.db_path = base_dir / "state.db"
        if self.audit_path is None:
            self.audit_path = base_dir / "audit.jsonl"
        return self

    @model_validator(mode="after")
    def _guard_db_audit_distinct(self) -> "Settings":
        """One-line lexical guard: the store and the audit log must differ.

        Runs after ``_default_watch_channels`` and ``_resolve_data_paths``.
        Pure lexical identity (``os.path.abspath`` + ``os.path.normpath``, no
        filesystem access); chosen values are preserved exactly. The store holds
        durable job state while the audit log stays an append-only text log --
        pointing both at one file would corrupt both.
        """
        assert self.db_path is not None and self.audit_path is not None
        if _lexical_path_key(self.db_path) == _lexical_path_key(self.audit_path):
            raise ValueError("db_path collides with audit_path")
        return self
