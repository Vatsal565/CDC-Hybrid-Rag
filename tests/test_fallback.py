"""FallbackLLM: the first working model from an ordered list, without re-hitting failed ones."""

import pytest

from services.query_api.llm import (
    FallbackLLM,
    LLMRateLimited,
    LLMUnavailable,
    Reply,
    Streaming,
)

MSGS = [{"role": "user", "content": "q"}]


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class Fake:
    """A model that fails with `error` (or answers `text`) and counts its calls."""

    def __init__(self, model, text="ok [1]", error=None):
        self.model, self.text, self.error, self.calls = model, text, error, 0

    def complete(self, messages, **extra):
        self.calls += 1
        if self.error:
            raise self.error
        return Reply(self.text, self.model)

    def stream(self, messages, **extra):
        self.calls += 1
        if self.error:
            raise self.error
        return Streaming(self.model, iter([w + " " for w in self.text.split(" ")]))


def chain(*models, cooldown=60.0):
    clock = Clock()
    return FallbackLLM(list(models), cooldown, clock), clock


def rate_limited(model="m"):
    return LLMRateLimited(f"{model} is rate limited (RateLimitError, status 429)")


def test_the_first_model_answers_when_it_works():
    a, b = Fake("a/1"), Fake("b/2")
    llm, _ = chain(a, b)
    assert llm.complete(MSGS).model == "a/1" and (a.calls, b.calls) == (1, 0)


def test_a_failing_model_falls_through_to_the_next_and_the_reply_names_who_answered():
    a, b, c = (
        Fake("a/1", error=rate_limited()),
        Fake("b/2", error=LLMUnavailable("down")),
        Fake("c/3"),
    )
    llm, _ = chain(a, b, c)
    reply = llm.complete(MSGS)
    assert reply.model == "c/3" and (a.calls, b.calls, c.calls) == (1, 1, 1)


def test_a_failed_model_is_skipped_until_its_cooldown_ends():
    a, b = Fake("a/1", error=rate_limited()), Fake("b/2")
    llm, clock = chain(a, b, cooldown=60)
    llm.complete(MSGS)
    llm.complete(MSGS)
    assert a.calls == 1 and b.calls == 2  # the second request didn't touch a/1
    clock.now += 61
    a.error = None
    assert llm.complete(MSGS).model == "a/1" and a.calls == 2  # recovered, preferred again


def test_a_failure_about_one_request_does_not_put_the_model_on_cooldown():
    a = Fake("a/1", error=LLMUnavailable("a/1 returned an empty answer", cool=False))
    b = Fake("b/2")
    llm, _ = chain(a, b)
    llm.complete(MSGS)
    a.error = None
    assert llm.complete(MSGS).model == "a/1"


def test_when_every_model_is_cooling_down_they_are_all_tried_soonest_recovery_first():
    a, b = Fake("a/1", error=rate_limited()), Fake("b/2", error=rate_limited())
    llm, clock = chain(a, b)
    with pytest.raises(LLMRateLimited):
        llm.complete(MSGS)
    clock.now += 10
    a.error = b.error = None
    b.text = "b ok"
    # both are cooling; a/1 failed first so it recovers first
    assert llm.complete(MSGS).model == "a/1"


def test_all_rate_limited_is_a_rate_limit_error_so_the_api_can_say_retry_later():
    llm, _ = chain(Fake("a/1", error=rate_limited()), Fake("b/2", error=rate_limited()))
    with pytest.raises(LLMRateLimited, match="all 2 models are rate limited"):
        llm.complete(MSGS)


def test_a_mix_of_failures_lists_each_model_and_status_and_nothing_else():
    a = Fake("a/1", error=rate_limited("a/1"))
    b = Fake("b/2", error=LLMUnavailable("b/2 failed (ServiceUnavailableError, status 503)"))
    llm, _ = chain(a, b)
    with pytest.raises(LLMUnavailable) as exc:
        llm.complete(MSGS)
    assert not isinstance(exc.value, LLMRateLimited)
    assert "a/1" in str(exc.value) and "503" in str(exc.value)


def test_no_usable_model_names_the_keys_to_set():
    llm = FallbackLLM([], skipped={"gemini/x": ["GEMINI_API_KEY"], "groq/y": ["GROQ_API_KEY"]})
    with pytest.raises(LLMUnavailable, match="GEMINI_API_KEY, GROQ_API_KEY"):
        llm.complete(MSGS)
    with pytest.raises(LLMUnavailable, match="GEMINI_API_KEY"):
        llm.stream(MSGS)


def test_streams_fail_over_before_the_first_token():
    a, b = Fake("a/1", error=rate_limited()), Fake("b/2", text="Late [1].")
    llm, _ = chain(a, b)
    streaming = llm.stream(MSGS)
    assert streaming.model == "b/2" and "".join(streaming.deltas).strip() == "Late [1]."


def test_a_stream_that_dies_midway_does_not_switch_models():
    def dying():
        yield "Late "
        raise LLMUnavailable("a/1 failed (APIError)")

    a, b = Fake("a/1"), Fake("b/2")
    a.stream = lambda messages, **extra: Streaming("a/1", dying())
    llm, _ = chain(a, b)
    streaming = llm.stream(MSGS)
    deltas = streaming.deltas
    got = [next(deltas)]
    with pytest.raises(LLMUnavailable):
        next(deltas)
    assert got == ["Late "] and b.calls == 0  # the client already holds a/1's text


def test_status_lists_cooldowns_and_models_left_out_for_missing_keys():
    a = Fake("a/1", error=rate_limited())
    llm = FallbackLLM([a, Fake("b/2")], 60, Clock(), skipped={"c/3": ["C_KEY"]})
    llm.complete(MSGS)
    rows = {r["model"]: r for r in llm.status()}
    assert rows["a/1"]["cooling_s"] == 60 and rows["b/2"]["cooling_s"] == 0
    assert rows["c/3"]["missing_keys"] == ["C_KEY"]
