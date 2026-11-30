# The Kafka path without a broker: fakes stand in for confluent_kafka's Producer, Message and Consumer.
import json

from opentelemetry.trace import SpanKind, StatusCode

from ft2_agent import producer, worker
from ft2_agent.llm import ModelError, StubModel

TASK = {"task_id": "refund-1042", "question": "Can I return order 1042 after 20 days?", "order_id": "1042"}


class FakeMessage:
    def __init__(self, key, value, headers, offset=7):
        self._key, self._value, self._headers, self._offset = key, value, headers, offset

    def key(self): return self._key
    def value(self): return self._value
    def headers(self): return self._headers
    def partition(self): return 2
    def offset(self): return self._offset
    def error(self): return None


class FakeProducer:
    def __init__(self):
        self.messages = []

    def produce(self, topic, key, value, headers, on_delivery):
        self.messages.append(FakeMessage(key.encode(), value.encode(), headers))

    def poll(self, timeout): return 0


def _send(tasks=(TASK,)):
    fake = FakeProducer()
    sent = producer.send_tasks(fake, list(tasks))
    return fake.messages, sent


def test_one_trace_from_send_to_answer(spans):
    (message,), [(task_id, trace_id)] = _send()
    worker.handle(message, model=StubModel(0, 0))

    finished = spans.get_finished_spans()
    by_name = {span.name: span for span in finished}
    assert {format(span.context.trace_id, "032x") for span in finished} == {trace_id}

    send, poll, process = by_name["send agent-tasks"], by_name["poll agent-tasks"], by_name["process agent-tasks"]
    assert (send.kind, poll.kind, process.kind) == (SpanKind.PRODUCER, SpanKind.CONSUMER, SpanKind.CONSUMER)
    assert poll.parent.span_id == process.parent.span_id == send.context.span_id
    assert by_name["invoke_agent support-agent"].parent.span_id == process.context.span_id
    assert process.attributes["messaging.kafka.message.key"] == task_id == "refund-1042"
    assert process.attributes["messaging.kafka.offset"] == 7
    assert process.attributes["messaging.destination.partition.id"] == "2"
    assert process.status.status_code == StatusCode.UNSET


def test_redelivery_joins_the_same_trace(spans):
    # A pod killed mid-task never commits, so the same message (same headers) is handled again by another pod.
    (message,), [(_, trace_id)] = _send()
    worker.handle(message, model=StubModel(0, 0))
    worker.handle(message, model=StubModel(0, 0))
    finished = spans.get_finished_spans()
    assert [span.name for span in finished].count("poll agent-tasks") == 2
    assert {format(span.context.trace_id, "032x") for span in finished} == {trace_id}


def test_malformed_message_is_recorded_and_skipped(spans):
    worker.handle(FakeMessage(b"bad", b'{"task_id": "bad"}', []))
    process = next(span for span in spans.get_finished_spans() if span.name == "process agent-tasks")
    assert process.status.status_code == StatusCode.ERROR
    assert process.attributes["error.type"] == "ValidationError"


def test_model_errors_are_retried_then_recorded(spans, monkeypatch):
    monkeypatch.setattr(worker.time, "sleep", lambda _: None)

    class FailingModel(StubModel):
        def step(self, messages, tools):
            raise ModelError("rate limited")

    (message,), _ = _send()
    worker.handle(message, model=FailingModel(0, 0))
    finished = spans.get_finished_spans()
    assert [span.name for span in finished].count("invoke_agent support-agent") == worker.MODEL_ATTEMPTS
    process = next(span for span in finished if span.name == "process agent-tasks")
    assert process.status.status_code == StatusCode.ERROR
    assert process.attributes["ft2.task.model_attempts"] == worker.MODEL_ATTEMPTS


def test_offset_is_committed_only_after_the_task(spans, monkeypatch):
    events = []
    (message,), _ = _send()

    class FakeConsumer:
        def poll(self, timeout):
            return message

        def commit(self, message, asynchronous):
            assert asynchronous is False
            events.append("commit")

    handle = worker.handle
    monkeypatch.setattr(worker, "handle", lambda msg, model=None: (handle(msg, model), events.append("handled")))
    worker.consume(FakeConsumer(), lambda: len(events) >= 2, model=StubModel(0, 0))
    assert events == ["handled", "commit"]


def test_count_gives_each_copy_its_own_task_id(tmp_path):
    path = tmp_path / "tasks.json"
    path.write_text(json.dumps([TASK, {**TASK, "task_id": "refund-1043"}]))
    tasks = producer.load_tasks(path, 5)
    assert len({task["task_id"] for task in tasks}) == 5
    assert tasks[4]["task_id"].startswith("refund-1042-")
