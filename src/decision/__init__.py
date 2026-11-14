"""Decision-model adapter over a shared conversation snapshot.

Single-call inference only: project the state, build the three
routing questions, call the provider exactly once, and validate
usage before answers so a billable reply keeps its reported usage even when
answers or the model id prove malformed.

Boundaries (accepted scope):
- No retries, requeue, polling, scheduling, budget policy, metrics, gold
  scoring, or report writing. No Discord, journal, ACK, or send side effects.
- ``participation`` (respond/observe) is the only routing signal; the other
  two answers exist so a deterministic override can cross-check the vote
  (address the assistant / explicit request, yet voted observe).
- ``sender_uid``/``reply_parent_status`` are NOT asked: sender identity is
  trusted SDK metadata upstream and reply-link state is structural context,
  neither needs a model vote.
- Importing this module or constructing the adapter performs no work: the
  SDK is imported lazily only when a live call is actually built, the API
  key comes from the composition root (never env/dotenv here), and the key
  is never repr'd or logged.

Internal layout: :mod:`decision.types`, :mod:`decision.contract`,
:mod:`decision.provider`, :mod:`decision.adapter`.
"""

from .adapter import DecisionAdapter
from .contract import (
    build_questions,
    validate_answers,
    validate_model_id,
    validate_usage,
)
from .provider import (
    _classify_sdk_error,  # noqa: F401 - test-imported shim
    make_sdk_provider,
)
from .types import (
    DECISION_BASE_URL,
    DECISION_MODEL,
    DECISION_MODEL_ID_RE,
    DECISION_TIMEOUT,
    PARTICIPATION_OPTIONS,
    QUESTION_IDS,
    DecisionDataError,
    DecisionError,
    DecisionProviderResult,
    DecisionResult,
)

__all__ = [
    "DECISION_BASE_URL",
    "DECISION_MODEL",
    "DECISION_MODEL_ID_RE",
    "DECISION_TIMEOUT",
    "PARTICIPATION_OPTIONS",
    "QUESTION_IDS",
    "DecisionAdapter",
    "DecisionDataError",
    "DecisionError",
    "DecisionProviderResult",
    "DecisionResult",
    "build_questions",
    "make_sdk_provider",
    "validate_answers",
    "validate_model_id",
    "validate_usage",
]
