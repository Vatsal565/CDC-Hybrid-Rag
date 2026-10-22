"""The LiteLLM wrapper, run against LiteLLM's own mock responses (no network, no key)."""

import pytest

litellm = pytest.importorskip("litellm")

import logging

from services.query_api.llm import (
    LITELLM_LOGGERS,
    LLM,
    LLMRateLimited,
    LLMUnavailable,
    configured_callbacks,
)

MSGS = [{"role": "user", "content": "hi"}]


@pytest.fixture
def llm(monkeypatch):
    monkeypatch.setenv("GEMINI_API_KEY", "test-key-not-real")
    return LLM("gemini/gemini-flash-latest", timeout_s=5, max_tokens=50)


def test_complete_returns_the_text(llm):
    reply = llm.complete(MSGS, mock_response="Late [1].")
    assert reply.text == "Late [1]." and reply.model == "gemini/gemini-flash-latest"


def test_stream_yields_the_text_in_pieces(llm):
    streaming = llm.stream(MSGS, mock_response="alerts were late")
    assert streaming.model == "gemini/gemini-flash-latest"
    pieces = list(streaming.deltas)
    assert len(pieces) >= 1 and "".join(pieces).strip() == "alerts were late"


def test_a_missing_key_says_which_variable_to_set(monkeypatch):
    for var in ("GEMINI_API_KEY", "GOOGLE_API_KEY"):
        monkeypatch.delenv(var, raising=False)
    model = LLM("gemini/gemini-flash-latest")
    assert model.missing_keys()
    with pytest.raises(LLMUnavailable, match="GEMINI_API_KEY"):
        model.complete(MSGS)


def test_the_same_wrapper_takes_groq_and_anthropic_models(monkeypatch):
    for model, var in (
        ("groq/llama-3.3-70b-versatile", "GROQ_API_KEY"),
        ("anthropic/claude-sonnet-5-5", "ANTHROPIC_API_KEY"),
    ):
        monkeypatch.delenv(var, raising=False)
        assert var in LLM(model).missing_keys()
        monkeypatch.setenv(var, "test-key-not-real")
        assert LLM(model).missing_keys() == []


def failing(monkeypatch, error):
    def boom(**kwargs):
        raise error

    monkeypatch.setattr(litellm, "completion", boom)


def test_a_rate_limit_is_its_own_error_and_never_echoes_the_provider_message(llm, monkeypatch):
    failing(
        monkeypatch,
        litellm.RateLimitError(
            message="quota exceeded for prompt: SECRET PASSAGE", llm_provider="gemini", model="m"
        ),
    )
    with pytest.raises(LLMRateLimited) as exc:
        llm.complete(MSGS)
    assert "SECRET" not in str(exc.value)


def test_other_provider_failures_are_unavailable(llm, monkeypatch):
    failing(
        monkeypatch,
        litellm.ServiceUnavailableError(message="boom SECRET", llm_provider="gemini", model="m"),
    )
    with pytest.raises(LLMUnavailable) as exc:
        llm.complete(MSGS)
    assert not isinstance(exc.value, LLMRateLimited) and "SECRET" not in str(exc.value)


def test_a_stream_error_surfaces_before_the_stream_is_returned(llm, monkeypatch):
    failing(monkeypatch, litellm.RateLimitError(message="slow", llm_provider="gemini", model="m"))
    with pytest.raises(LLMRateLimited):
        llm.stream(MSGS)


def test_each_provider_gets_only_the_parameters_it_takes():
    gem = LLM("gemini/gemini-3.8-flash")._kwargs([])
    assert "temperature" not in gem and gem["reasoning_effort"] == "low"
    groq = LLM("groq/openai/gpt-oss-120b")._kwargs([])
    assert groq["temperature"] == 0 and groq["reasoning_effort"] == "low"
    claude = LLM("anthropic/claude-sonnet-5-5")._kwargs([])
    assert claude["temperature"] == 0 and "reasoning_effort" not in claude


def test_litellm_retries_are_never_requested():
    # num_retries makes LiteLLM import tenacity and raise a bare Exception that hides the
    # provider's real status (seen live): failover is ours.
    assert "num_retries" not in LLM("gemini/gemini-3.8-flash")._kwargs([])


def test_litellm_logging_is_silenced_so_prompts_cannot_reach_our_logs(llm):
    llm.missing_keys()
    assert litellm.suppress_debug_info and litellm.turn_off_message_logging
    for name in LITELLM_LOGGERS:
        lg = logging.getLogger(name)
        assert lg.level == logging.CRITICAL and not lg.propagate


def test_a_configured_callback_stops_prompts_from_being_sent(llm, monkeypatch):
    monkeypatch.setattr(litellm, "success_callback", ["langfuse"])
    assert configured_callbacks() == ["success_callback"]
    with pytest.raises(LLMUnavailable, match="refusing to send prompts"):
        llm.complete(MSGS, mock_response="hi")
    monkeypatch.setattr(litellm, "success_callback", [])
    assert configured_callbacks() == []


def test_litellms_own_cache_hook_name_is_not_mistaken_for_an_exporter(monkeypatch):
    # After its first call LiteLLM lists "cache" in these (seen live); that must not block calls.
    for name in ("success_callback", "input_callback", "_async_success_callback"):
        monkeypatch.setattr(litellm, name, ["cache"])
    assert configured_callbacks() == []


def test_an_enabled_response_cache_is_refused(monkeypatch):
    monkeypatch.setattr(litellm, "cache", object())  # a shared cache could cross callers
    assert configured_callbacks() == ["cache"]


def test_build_llm_leaves_out_models_without_a_key(monkeypatch):
    from services.query_api.llm import build_llm

    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setenv("GEMINI_API_KEY", "test-key-not-real")
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    chain = build_llm(
        ["anthropic/claude-sonnet-5-5", "groq/openai/gpt-oss-120b", "gemini/gemini-3.8-flash"],
        timeout_s=5,
        max_tokens=50,
        cooldown_s=60,
    )
    assert [m.model for m in chain.models] == [
        "groq/openai/gpt-oss-120b",
        "gemini/gemini-3.8-flash",
    ]
    assert chain.skipped == {"anthropic/claude-sonnet-5-5": ["ANTHROPIC_API_KEY"]}


def test_the_chain_answers_from_the_first_model_with_a_key(monkeypatch):
    from services.query_api.llm import build_llm

    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setenv("GROQ_API_KEY", "test-key-not-real")
    chain = build_llm(["anthropic/claude-sonnet-5-5", "groq/openai/gpt-oss-120b"], 5, 50, 60)
    reply = chain.complete(MSGS, mock_response="Late [1].")
    assert reply.text == "Late [1]." and reply.model == "groq/openai/gpt-oss-120b"


def test_a_blank_key_counts_as_missing(monkeypatch):
    # .env.example ships ANTHROPIC_API_KEY= (empty); LiteLLM would call with it and get a 401.
    for var in ("ANTHROPIC_API_KEY", "GEMINI_API_KEY", "GROQ_API_KEY"):
        monkeypatch.setenv(var, "   ")
    assert LLM("anthropic/claude-sonnet-5-5").missing_keys() == ["ANTHROPIC_API_KEY"]
    assert LLM("gemini/gemini-3.8-flash").missing_keys() == ["GEMINI_API_KEY"]
    assert LLM("groq/openai/gpt-oss-120b").missing_keys() == ["GROQ_API_KEY"]


def test_the_providers_status_is_kept_on_the_error(llm, monkeypatch):
    def boom(**kwargs):
        raise litellm.NotFoundError(message="no such model", llm_provider="gemini", model="m")

    monkeypatch.setattr(litellm, "completion", boom)
    with pytest.raises(LLMUnavailable) as exc:
        llm.complete(MSGS)
    assert exc.value.status == 404
