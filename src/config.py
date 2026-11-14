"""Typed settings for thyca-discord-mcp.

Precedence (highest first): constructor args, environment variables,
then the project-local ``.env`` file. Env names match field names
case-insensitively, e.g. ``DISCORD_TOKEN``.
"""

import os
import re
from pathlib import Path

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from decision.types import DECISION_MODEL, DECISION_MODEL_ID_RE

PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Decision-model routing. Provider name → API base URL.
DECISION_PROVIDERS = {
    "typesafe": "https://api.typesafe.ai",
}
DEFAULT_DECISION_PROVIDER = "typesafe"
DEFAULT_DECISION_MODEL = DECISION_MODEL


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

    model_config = SettingsConfigDict(env_file=PROJECT_ROOT / ".env", extra="ignore")

    discord_token: SecretStr = Field(description="Discord bot token. Never log or echo.")
    owner_uid: int = Field(description="Discord user ID of the owner.")
    guild_id: int = Field(description="Guild (server) ID the bot is scoped to.")
    default_channel_id: int = Field(description="Channel used when a tool omits channel_id.")
    target_bot_id: str = Field(
        default="march7th",
        description="Target bot whose fixed DM session receives auto-reply turns. "
        "Required-effective: empty or invalid values fail Settings construction.",
    )
    audit_path: Path = Field(default=PROJECT_ROOT / "audit.jsonl")
    db_path: Path = Field(
        default=PROJECT_ROOT / "state.db",
        description="SQLite store (outbox in Phase 2a; jobs/decision-model follow).",
    )
    watch_channel_ids: list[int] = Field(
        default_factory=list,
        description="Channels captured into the outbox. Empty means [default_channel_id].",
    )
    intent_message_content: bool = True
    intent_members: bool = True
    chunk_guilds_at_startup: bool = True
    thyca_base_url: str = Field(
        default="http://127.0.0.1:8765",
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
    decision_provider: str = Field(
        default=DEFAULT_DECISION_PROVIDER,
        description="Decision-model provider name (maps to an API base URL).",
    )
    decision_model: str = Field(
        default=DEFAULT_DECISION_MODEL,
        description="Decision model id (format jev-MAJOR.MINOR.PATCH). "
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

    @field_validator("decision_provider", mode="before")
    @classmethod
    def _validate_decision_provider(cls, value: object) -> object:
        if not isinstance(value, str):
            raise ValueError("must be a provider name string")
        stripped = value.strip().lower()
        if stripped not in DECISION_PROVIDERS:
            allowed = ", ".join(sorted(DECISION_PROVIDERS))
            raise ValueError(f"must be one of: {allowed}")
        return stripped

    @field_validator("decision_model", mode="before")
    @classmethod
    def _validate_decision_model(cls, value: object) -> object:
        if not isinstance(value, str):
            raise ValueError("must be a model id string")
        stripped = value.strip()
        if DECISION_MODEL_ID_RE.fullmatch(stripped) is None:
            raise ValueError(
                "must be a decision model id jev-MAJOR.MINOR.PATCH "
                f"(e.g. {DEFAULT_DECISION_MODEL})"
            )
        return stripped

    @property
    def decision_base_url(self) -> str:
        """Resolved API base URL for the configured decision provider."""
        return DECISION_PROVIDERS[self.decision_provider]

    @model_validator(mode="after")
    def _default_watch_channels(self) -> "Settings":
        """Empty/missing watch list falls back to the default channel."""
        if not self.watch_channel_ids:
            self.watch_channel_ids = [self.default_channel_id]
        return self

    @model_validator(mode="after")
    def _guard_db_audit_distinct(self) -> "Settings":
        """One-line lexical guard: the store and the audit log must differ.

        Runs after ``_default_watch_channels``. Pure lexical identity
        (``os.path.abspath`` + ``os.path.normpath``, no filesystem access);
        chosen values are preserved exactly. The store holds durable job
        state while the audit log stays an append-only text log -- pointing
        both at one file would corrupt both.
        """
        if _lexical_path_key(self.db_path) == _lexical_path_key(self.audit_path):
            raise ValueError("db_path collides with audit_path")
        return self
