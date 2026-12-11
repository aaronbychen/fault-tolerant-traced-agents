# Seeded faults and the fact-based diagnosis: each fault gives a wrong answer with every step green, the worker
# reads the fault from the message, and the check marks the step that broke.
import json

import pytest
from opentelemetry.trace import StatusCode

from ft2_agent import diagnosis, faults, producer, worker
from ft2_agent.agent import run_task
from ft2_agent.llm import StubModel
from test_kafka import FakeProducer

REFUND = json.loads(producer.TEST_TASKS.read_text())[0]  # refund-1042, delivered 2026-10-24


@pytest.fixture(autouse=True)
def capture(monkeypatch):
    monkeypatch.setenv("OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT", "true")


def _answer(fault):
    with faults.injected(fault):
        return run_task("t", REFUND["question"], model=StubModel(0, 0))


def test_each_fault_changes_the_answer_but_no_step_fails(spans):
    clean = _answer(None).answer
    assert "2026-10-24" in clean and "14 days" in clean
    assert "30 days" in _answer("stale_policy").answer
    assert "2026-11-14" in _answer("wrong_order").answer
    assert "30 days" in _answer("model_ignores_tools").answer
    assert all(span.status.status_code == StatusCode.UNSET for span in spans.get_finished_spans())
    assert faults.active() is None  # the fault ends with its task


def _handle(fault):
    fake = FakeProducer()
    producer.send_tasks(fake, producer.with_fault([REFUND], fault))
    worker.handle(fake.messages[0], model=StubModel(0, 0))


@pytest.mark.parametrize("fault, blamed", [("stale_policy", "execute_tool search_policies"),
                                           ("model_ignores_tools", "chat stub-model")])
def test_worker_marks_the_faulty_step(spans, fault, blamed):
    _handle(fault)
    finished = spans.get_finished_spans()
    check = next(s for s in finished if s.name == "check answer")
    parent = next(s for s in finished if s.context.span_id == check.parent.span_id)
    assert parent.name == blamed
    assert check.attributes["ft2.check.method"] == "facts"
    assert next(s for s in finished if s.name == "process agent-tasks").attributes["ft2.task.fault"] == fault


def test_wrong_order_is_missed_by_the_original_phrases(spans):
    # The verdict does not depend on the delivery date, so "14 days" and "not eligible" still appear.
    _handle("wrong_order")
    check = next(s for s in spans.get_finished_spans() if s.name == "check answer")
    assert check.attributes["ft2.check.result"] == "pass"


def test_producer_records_the_ground_truth():
    [task] = producer.with_fault([REFUND], "wrong_order")
    assert task["fault"] == "wrong_order" and task["expected"]["faulty_step"] == "lookup_order"


def test_diagnosis_scores_the_two_methods():
    rows = [diagnosis.run_case(task, fault) for task in json.loads(producer.TEST_TASKS.read_text())
            for fault in (None, *faults.FAULTS)
            if fault != "wrong_order" or task["expected"]["facts"].get("delivered_date")]
    seeded = [r for r in rows if r["fault"] != "none"]
    assert not any(r["caught"] for r in rows if r["fault"] == "none")
    assert all(r["caught"] for r in seeded)
    assert all(r["facts_blamed"] == r["true_step"] for r in seeded)
    assert [r["phrases_blamed"] for r in seeded if r["fault"] == "wrong_order"] == ["search_policies"] * 2
