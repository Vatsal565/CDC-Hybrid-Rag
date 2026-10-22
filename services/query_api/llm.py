"""Chat models through LiteLLM (https://docs.litellm.ai), with automatic fallback.

`LLM_MODELS` is an ordered list of LiteLLM model strings, best first, across providers:
Anthropic (`anthropic/...`, ANTHROPIC_API_KEY), Google AI Studio (`gemini/...`, GEMINI_API_KEY)
and Groq (`groq/...`, GROQ_API_KEY). `FallbackLLM` tries them in order and moves to the next
when one is rate limited, overloaded, timing out or otherwise failing, so a free tier running
out of quota, or a provider having a bad minute, doesn't take /answer down. Models whose key
isn't set are skipped. LiteLLM reads each key from the environment: none is held or logged here.

Retrying is this module's job, not LiteLLM's: `num_retries` makes LiteLLM import an optional
package and raise a bare Exception that hides the real status, so it is never set.

A model that fails is put on cooldown (`LLM_COOLDOWN_S`) so the next requests skip it instead
of waiting out its timeout again; if every model is cooling down they are tried anyway, soonest
to recover first. A stream can fail over only before its first token: after that the client has
text from one model, so a later failure ends the stream with an error.

Errors carry model names, exception types and HTTP statuses only, never a provider message:
those can echo the prompt, and the prompt holds retrieved passages.
"""

import contextlib
import logging
import os
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass

from prometheus_client import Counter

log = logging.getLogger("query_api")

CALLS = Counter("llm_calls_total", "LLM calls", ["model", "outcome"])  # ok|rate_limited|unavailable
LITELLM_LOGGERS = ("LiteLLM", "LiteLLM Router", "LiteLLM Proxy")
CALLBACK_LISTS = (
    "callbacks",
    "success_callback",
    "failure_callback",
    "input_callback",
    "_async_success_callback",
    "_async_failure_callback",
)
# LiteLLM adds this name to its own callback lists after the first call (verified: it is its
# internal cache hook, not an exporter). Whether a response cache is actually on is checked
# separately, because a shared cache could serve one caller's answer to another.
INTERNAL_CALLBACKS = {"cache"}
# The three supported providers' key variables. A blank value counts as missing: LiteLLM
# treats an empty ANTHROPIC_API_KEY= (as in .env.example) as set and then fails with a 401.
PROVIDER_KEYS = {
    "anthropic": "ANTHROPIC_API_KEY",
    "gemini": "GEMINI_API_KEY",
    "groq": "GROQ_API_KEY",
}


class LLMUnavailable(Exception):
    """The model can't answer right now (not configured, provider down, bad key, timeout).
    `cool` False: the failure was about this one request, so don't skip the model afterwards.
    `status` is the provider's HTTP status when there was one."""

    def __init__(self, message: str, cool: bool = True, status: int | None = None):
        super().__init__(message)
        self.cool, self.status = cool, status


class LLMRateLimited(LLMUnavailable):
    """The provider refused for rate or quota. Free tiers hit this; retry later."""


@dataclass(frozen=True)
class Reply:
    text: str
    model: str  # the model that actually answered


@dataclass(frozen=True)
class Streaming:
    model: str
    deltas: Iterator[str]


def litellm_quiet():
    """Import LiteLLM with its own logging and exporting off. Its error logs can echo the whole
    request (our passages), and it sends prompts to any callback or exporter configured, so
    neither may be on: our logs carry doc ids only."""
    import litellm

    litellm.suppress_debug_info = True
    litellm.turn_off_message_logging = True
    for name in LITELLM_LOGGERS:
        lg = logging.getLogger(name)
        lg.setLevel(logging.CRITICAL)
        lg.propagate = False
    return litellm


def configured_callbacks() -> list[str]:
    """Names of LiteLLM settings that would export prompts or share responses (empty: safe)."""
    litellm = litellm_quiet()
    found = [
        name
        for name in CALLBACK_LISTS
        if any(cb not in INTERNAL_CALLBACKS for cb in getattr(litellm, name, None) or [])
    ]
    if getattr(litellm, "cache", None) is not None:
        found.append("cache")
    return found


def provider_params(model: str) -> dict:
    """What each provider takes. `drop_params` removes whatever a model still rejects."""
    if model.startswith("gemini/"):
        # Gemini 3+ deprecates `temperature`; "low" caps its hidden thinking, which otherwise
        # eats max_tokens and returns an empty answer (verified: finish_reason=length).
        return {"reasoning_effort": "low"}
    if model.startswith("groq/"):
        return {"temperature": 0, "reasoning_effort": "low"}
    return {"temperature": 0}  # Anthropic and anything else; no extended thinking


class LLM:
    """One model."""

    def __init__(self, model: str, timeout_s: float = 30.0, max_tokens: int = 1024):
        self.model, self.timeout_s, self.max_tokens = model, timeout_s, max_tokens

    def missing_keys(self) -> list[str]:
        """Names of the environment variables this model still needs (empty: configured)."""
        if var := PROVIDER_KEYS.get(self.model.split("/", 1)[0]):
            return [] if os.environ.get(var, "").strip() else [var]
        litellm = litellm_quiet()
        try:
            check = litellm.validate_environment(model=self.model)
        except Exception:  # noqa: BLE001 - an unknown model string: the first call says so
            return []
        return [] if check.get("keys_in_environment") else list(check.get("missing_keys", []))

    def _kwargs(self, messages: list[dict], **extra) -> dict:
        return {
            "model": self.model,
            "messages": messages,
            **provider_params(self.model),
            "max_tokens": self.max_tokens,
            "timeout": self.timeout_s,
            "drop_params": True,
            **extra,
        }

    def _fail(self, exc: Exception) -> LLMUnavailable:
        status = getattr(exc, "status_code", None)
        log.warning("llm %s failed: %s (status %s)", self.model, type(exc).__name__, status)
        detail = f"{type(exc).__name__}, status {status}" if status else type(exc).__name__
        if status == 429 or "RateLimit" in type(exc).__name__:
            return LLMRateLimited(f"{self.model} is rate limited ({detail})", status=status)
        return LLMUnavailable(f"{self.model} failed ({detail})", status=status)

    def _guard(self) -> None:
        if callbacks := configured_callbacks():
            raise LLMUnavailable(f"refusing to send prompts: LiteLLM callbacks set: {callbacks}")
        if missing := self.missing_keys():
            raise LLMUnavailable(f"no LLM key for {self.model}: set {', '.join(missing)}")

    def complete(self, messages: list[dict], **extra) -> Reply:
        litellm = litellm_quiet()
        self._guard()
        try:
            resp = litellm.completion(**self._kwargs(messages, **extra))
            text = resp.choices[0].message.content or ""
        except Exception as exc:  # noqa: BLE001 - LiteLLM raises one type per provider
            raise self._fail(exc) from None
        if not text.strip():
            raise LLMUnavailable(f"{self.model} returned an empty answer", cool=False)
        return Reply(text, self.model)

    def stream(self, messages: list[dict], **extra) -> Streaming:
        """Text deltas. The first one is fetched before returning, so a bad key, a quota error
        or a timeout raises here, before the HTTP response starts."""
        litellm = litellm_quiet()
        self._guard()
        try:
            source = litellm.completion(**self._kwargs(messages, stream=True, **extra))
            chunks = iter(source)
            first = self._next_text(chunks)
        except LLMUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001 - LiteLLM raises one type per provider
            raise self._fail(exc) from None
        if first is None:
            raise LLMUnavailable(f"{self.model} returned an empty answer", cool=False)
        return Streaming(self.model, self._relay(first, chunks, source))

    @staticmethod
    def _next_text(chunks) -> str | None:
        for chunk in chunks:
            if chunk.choices and (text := chunk.choices[0].delta.content):
                return text
        return None

    def _relay(self, first: str, chunks, source) -> Iterator[str]:
        """The first text, then the rest; closing this (a client that went away) closes the
        provider's stream too."""
        try:
            yield first
            yield from self._texts(chunks)
        finally:
            if close := getattr(source, "close", None):
                with contextlib.suppress(Exception):  # nothing useful to do if closing fails
                    close()

    def _texts(self, chunks) -> Iterator[str]:
        try:
            for chunk in chunks:
                if chunk.choices and (text := chunk.choices[0].delta.content):
                    yield text
        except Exception as exc:  # noqa: BLE001 - LiteLLM raises one type per provider
            raise self._fail(exc) from None


class FallbackLLM:
    """The first model that works, from an ordered list. Same interface as `LLM`."""

    def __init__(
        self,
        models: list[LLM],
        cooldown_s: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
        skipped: dict[str, list[str]] | None = None,
    ):
        self.models, self.cooldown_s, self.clock = models, cooldown_s, clock
        self.skipped = skipped or {}  # model -> the key variables it is missing
        self._until: dict[str, float] = {}
        self._lock = threading.Lock()

    @property
    def model(self) -> str:
        """The preferred model (for logs); each reply names the one that really answered."""
        return self.models[0].model if self.models else "none"

    def _order(self) -> list[LLM]:
        now = self.clock()
        with self._lock:
            ready = [m for m in self.models if self._until.get(m.model, 0.0) <= now]
            cooling = [m for m in self.models if m not in ready]
            cooling.sort(key=lambda m: self._until[m.model])
        return ready + cooling

    def _failed(self, m: LLM, exc: LLMUnavailable) -> None:
        outcome = "rate_limited" if isinstance(exc, LLMRateLimited) else "unavailable"
        CALLS.labels(m.model, outcome).inc()
        if exc.cool:
            with self._lock:
                self._until[m.model] = self.clock() + self.cooldown_s
        log.warning("llm %s unavailable (%s): trying the next model", m.model, outcome)

    def _try(self, call: Callable[[LLM], object]):
        if not self.models:
            keys = sorted({k for ks in self.skipped.values() for k in ks})
            raise LLMUnavailable(f"no LLM key is set: set one of {', '.join(keys) or 'the keys'}")
        errors: list[LLMUnavailable] = []
        for m in self._order():
            try:
                result = call(m)
            except LLMUnavailable as exc:
                self._failed(m, exc)
                errors.append(exc)
                continue
            CALLS.labels(m.model, "ok").inc()
            return result
        if all(isinstance(e, LLMRateLimited) for e in errors):
            raise LLMRateLimited(f"all {len(errors)} models are rate limited; retry shortly")
        raise LLMUnavailable("no model could answer: " + "; ".join(str(e) for e in errors))

    def complete(self, messages: list[dict], **extra) -> Reply:
        return self._try(lambda m: m.complete(messages, **extra))

    def stream(self, messages: list[dict], **extra) -> Streaming:
        return self._try(lambda m: m.stream(messages, **extra))

    def status(self) -> list[dict]:
        """For logs and tests: each model, whether it is cooling down, and the skipped ones."""
        now = self.clock()
        with self._lock:
            rows = [
                {"model": m.model, "cooling_s": max(0.0, self._until.get(m.model, 0.0) - now)}
                for m in self.models
            ]
        return rows + [{"model": k, "missing_keys": v} for k, v in self.skipped.items()]


def build_llm(
    models: list[str], timeout_s: float, max_tokens: int, cooldown_s: float
) -> FallbackLLM:
    """The configured chain with the models that have no key left out (and remembered)."""
    usable, skipped = [], {}
    for name in models:
        llm = LLM(name, timeout_s, max_tokens)
        if missing := llm.missing_keys():
            skipped[name] = missing
        else:
            usable.append(llm)
    return FallbackLLM(usable, cooldown_s, skipped=skipped)
