"""Decision-model shared types: constants, errors, and result shapes.

Bottom of the decision-model dependency graph: no imports from sibling
decision modules, so :mod:`decision.contract`, :mod:`decision.provider`,
and :mod:`decision.adapter` can all depend on this module without cycles.
"""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

DECISION_MODEL = "jev-1.13.0"
DECISION_BASE_URL = "https://api.typesafe.ai"
DECISION_TIMEOUT = 10.0
# Configured model id (provider-agnostic; what the user sets in .env).
DECISION_MODEL_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
# Untrusted response ``model`` retained in error metadata only when it
# matches a known provider shape (never arbitrary/canary text).
DECISION_SAFE_RESPONSE_MODEL_RE = re.compile(
    r"(?:jev-[0-9]+\.[0-9]+\.[0-9]+|drex-[A-Za-z0-9]+(?:[.-][A-Za-z0-9]+)*)"
)

QUESTION_IDS = (
    "addressee",
    "explicit_assistant_request",
    "participation",
)
PARTICIPATION_OPTIONS = ("respond", "observe")


class DecisionDataError(ValueError):
    """Raised when answers, usage, or a model id violate the decision contract."""


@dataclass
class DecisionError(Exception):
    """Bounded, key-free decision-model failure metadata."""

    kind: str  # auth | network | timeout | validation | unknown
    status: int | None = None
    detail: str = ""
    unknown_billing: bool = True
    usage: dict | None = None
    model: str | None = None

    def __str__(self) -> str:
        status = f" status={self.status}" if self.status is not None else ""
        detail = f" detail={self.detail[:120]}" if self.detail else ""
        return f"{self.kind}{status}{detail}"


@dataclass
class DecisionProviderResult:
    """Raw-normalized single-call result from any provider (SDK or fake)."""

    answers: dict
    usage: dict
    model: str
    latency_ms: int


@dataclass(frozen=True)
class DecisionResult:
    """Validated single-call decision-model outcome.

    ``sender_uid`` is trusted SDK metadata upstream (never a model vote);
    ``participation`` is the routing signal, cross-checked against
    ``addressee``/``explicit_assistant_request`` by the caller.
    """

    answers: dict[str, Any]
    usage: dict[str, int]
    model: str
    latency_ms: int

    @property
    def addressee(self) -> str:
        return self.answers["addressee"]["choice"]

    @property
    def explicit_assistant_request(self) -> float:
        return self.answers["explicit_assistant_request"]["noul"]

    @property
    def participation(self) -> str:
        return self.answers["participation"]["choice"]


ProviderCallable = Callable[[dict[str, Any], dict[str, Any]], Awaitable[DecisionProviderResult]]
