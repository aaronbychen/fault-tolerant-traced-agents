# The real-model client without a network: a fake stands in for the OpenAI SDK client. Checks the message and
# tool format sent to the API, the turn read back, the error mapping, and that the agent loop runs on it.
import json
from types import SimpleNamespace

import httpx
import openai
import pytest

from ft2_agent.agent import run_task
from ft2_agent.llm import ChatCompletionsModel, ModelError, get_model

BASE_URL = "https://llm.example.com/v1/"


def _response(content=None, calls=(), finish="stop"):
    tool_calls = [SimpleNamespace(id=f"call_{i}", function=SimpleNamespace(name=name, arguments=args))
                  for i, (name, args) in enumerate(calls)]
    message = SimpleNamespace(content=content, tool_calls=tool_calls or None)
    return SimpleNamespace(id="resp-1", model="some-model-001", choices=[SimpleNamespace(message=message, finish_reason=finish)],
                           usage=SimpleNamespace(prompt_tokens=120, completion_tokens=30))


class FakeClient:
    def __init__(self, *responses):
        self.responses, self.requests = list(responses), []
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._create))

    def _create(self, **request):
        self.requests.append(request)
        reply = self.responses.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply


def _model(client, base_url=None, provider=None):
    return ChatCompletionsModel("key", "some-model", base_url, provider=provider, client=client)


def test_agent_loop_runs_on_the_real_client(spans):
    client = FakeClient(
        _response(calls=[("search_policies", '{"query": "refund window"}'), ("lookup_order", '{"order_id": "1042"}')],
                  finish="tool_calls"),
        _response(content="No. The refund window is 14 days, so a return after 20 days is not eligible."))
    result = run_task("t", "Can I return order 1042 after 20 days?", model=_model(client, BASE_URL, "example"))

    assert result.tools_used == ["search_policies", "lookup_order"]
    assert "not eligible" in result.answer
    second = client.requests[1]
    assert second["tools"][0]["type"] == "function"
    assistant, tool = second["messages"][2], second["messages"][3]
    assert json.loads(assistant["tool_calls"][1]["function"]["arguments"]) == {"order_id": "1042"}
    assert tool["role"] == "tool" and json.loads(tool["content"])[0]["doc_id"] == "refund-policy"

    chat = next(s for s in spans.get_finished_spans() if s.name == "chat some-model")
    assert chat.attributes["gen_ai.provider.name"] == "example"
    assert chat.attributes["gen_ai.usage.input_tokens"] == 120
    assert chat.attributes["gen_ai.response.model"] == "some-model-001"


def test_malformed_tool_arguments_reach_the_tool_check(spans):
    client = FakeClient(_response(calls=[("lookup_order", "{not json")], finish="tool_calls"),
                        _response(content="Sorry, I could not look that order up."))
    result = run_task("t", "Where is order 1042?", model=_model(client))
    assert result.steps[1] == {"type": "tool", "name": "lookup_order", "arguments": {}, "ok": False}


def test_rate_limit_is_a_retryable_model_error():
    request = httpx.Request("POST", "https://api.openai.com/v1/chat/completions")
    error = openai.RateLimitError("slow down", response=httpx.Response(429, request=request), body=None)
    with pytest.raises(ModelError):
        _model(FakeClient(error)).step([{"role": "user", "content": "hi"}], [])


def test_real_model_needs_key_and_model(monkeypatch):
    monkeypatch.setenv("STUB_MODEL", "0")
    monkeypatch.delenv("LLM_API_KEY", raising=False)
    with pytest.raises(ModelError, match="LLM_API_KEY"):
        get_model()
    monkeypatch.setenv("LLM_API_KEY", "key")
    monkeypatch.setenv("LLM_MODEL", "some-model")
    monkeypatch.setenv("LLM_BASE_URL", "")
    model = get_model()
    assert model.provider == "openai" and model.name == "some-model"
