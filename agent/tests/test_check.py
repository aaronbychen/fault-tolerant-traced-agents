# The answer check and replay: the seeded silent failure (last year's refund policy) is marked on the search
# step, a correct run passes, and a replay starts a new trace linked to the original.
from types import SimpleNamespace

import pytest
from confluent_kafka import KafkaError
from opentelemetry.trace import StatusCode

from ft2_agent import producer, tools, worker
from ft2_agent.llm import StubModel
from test_kafka import TASK, FakeMessage, FakeProducer, _send

EXPECTED = {"answer_contains": ["14 days", "not eligible"]}


@pytest.fixture(autouse=True)
def capture(monkeypatch):
    monkeypatch.setenv("OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT", "true")


def _run(spans):
    (message,), _ = _send([{**TASK, "expected": EXPECTED}])
    worker.handle(message, model=StubModel(0, 0))
    by_name = {span.name: span for span in spans.get_finished_spans()}
    return by_name, by_name["check answer"]


def test_stale_policy_is_blamed_on_search(spans, monkeypatch):
    monkeypatch.setattr(tools, "POLICY_DIR", tools.DATA_DIR / "policies_archive")
    by_name, check = _run(spans)
    search = by_name["execute_tool search_policies"]
    assert search.status.status_code == StatusCode.UNSET  # every step reports success...
    assert check.parent.span_id == search.context.span_id  # ...and the check marks the search step
    assert check.status.status_code == StatusCode.ERROR
    assert "refund-policy-2025" in check.status.description
    assert check.attributes["ft2.check.missing"] == ("14 days", "not eligible")
    assert by_name["process agent-tasks"].attributes["ft2.check.result"] == "fail"


def test_correct_answer_passes(spans):
    by_name, check = _run(spans)
    assert check.parent.span_id == by_name["process agent-tasks"].context.span_id
    assert check.status.status_code == StatusCode.UNSET
    assert by_name["process agent-tasks"].attributes["ft2.check.result"] == "pass"


def test_replay_is_a_new_trace_linked_to_the_original(spans):
    (original,), [(_, original_trace)] = _send()
    fake = FakeProducer()
    [(_, replay_trace)] = producer.send_tasks(fake, [TASK], links=producer.replay_links(original))
    send = [s for s in spans.get_finished_spans() if s.name == "send agent-tasks"][-1]
    assert replay_trace != original_trace
    assert format(send.links[0].context.trace_id, "032x") == original_trace


def test_find_message_returns_the_first_match_or_none():
    eof = SimpleNamespace(code=lambda: KafkaError._PARTITION_EOF)

    class FakeConsumer:
        def __init__(self, messages):
            self.messages = messages

        def list_topics(self, topic, timeout):
            return SimpleNamespace(topics={topic: SimpleNamespace(partitions={0: None, 1: None})})

        def assign(self, partitions):
            pass

        def poll(self, timeout):
            return self.messages.pop(0) if self.messages else None

    def end(partition):
        return SimpleNamespace(error=lambda: eof, partition=lambda: partition)

    first, again = FakeMessage(b"refund-1042", b"{}", [], offset=3), FakeMessage(b"refund-1042", b"{}", [], offset=9)
    other = FakeMessage(b"refund-1043", b"{}", [])
    assert producer.find_message(FakeConsumer([other, first, again]), "refund-1042") is first
    assert producer.find_message(FakeConsumer([other, end(0), end(1)]), "refund-1042") is None
