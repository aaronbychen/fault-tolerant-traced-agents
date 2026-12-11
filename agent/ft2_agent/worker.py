# Kafka worker: takes one task at a time from the topic, runs it inside the producer's trace, and commits
# the offset only after the task finishes. A worker that dies mid-task leaves the offset uncommitted, so
# the task is delivered again, to another pod, under the same task_id and trace (at-least-once delivery).
#
#   python -m ft2_agent.worker
import logging
import os
import signal
import sys
import time

from opentelemetry import propagate
from opentelemetry.trace import SpanKind
from pydantic import ValidationError

from . import check, faults, messaging, telemetry
from .agent import run_task
from .llm import Model, ModelError

MODEL_ATTEMPTS = 3
log = logging.getLogger("ft2_agent.worker")


def handle(message, model: Model | None = None) -> None:
    """Run one task. Never raises for a bad message or a failed task: those are recorded on the trace and skipped."""
    parent = propagate.extract(messaging.from_headers(message.headers()))
    key = message.key().decode(errors="replace") if message.key() else None
    position = {"partition": message.partition(), "offset": message.offset()}

    # The attempt marker: a span that ends as soon as the task is picked up, so it is exported within the
    # short batch delay main() sets. If this pod is killed mid-task, its other spans are lost, but this one
    # shows which pod started the task and when.
    with telemetry.tracer().start_as_current_span(
        f"poll {messaging.TOPIC}", context=parent, kind=SpanKind.CONSUMER,
        attributes=messaging.span_attributes("poll", key, **position),
    ):
        pass
    log.info("picked up %s at %s", key, position)

    with telemetry.tracer().start_as_current_span(
        f"process {messaging.TOPIC}", context=parent, kind=SpanKind.CONSUMER,
        attributes=messaging.span_attributes("process", key, **position),
    ) as span:
        try:
            task = messaging.TaskMessage.model_validate_json(message.value())
        except ValidationError as error:
            # Skipped, not retried: a malformed message would fail on every pod and block its partition.
            telemetry.record_error(span, error)
            log.warning("skipping malformed message at %s: %s", position, error.errors()[0]["msg"])
            return

        if task.fault:
            span.set_attribute("ft2.task.fault", task.fault)  # the ground truth, kept on the trace
        for attempt in range(1, MODEL_ATTEMPTS + 1):
            span.set_attribute("ft2.task.model_attempts", attempt)
            try:
                with check.recording(span.get_span_context().trace_id) as spans, faults.injected(task.fault):
                    result = run_task(task.task_id, task.question, model=model)
            except ModelError as error:  # rate limits and timeouts: worth another try
                if attempt == MODEL_ATTEMPTS:
                    return _give_up(span, task.task_id, error)
                time.sleep(attempt)
            except Exception as error:  # step limit or a bug: the same input would fail again
                return _give_up(span, task.task_id, error)
            else:
                log.info("answered %s (trace %s): %s", task.task_id, result.trace_id, result.answer)
                if task.expected and not check.check(result.answer, task.expected, spans, span):
                    log.warning("check failed for %s: the answer contradicts the known answer", task.task_id)
                return


def _give_up(span, task_id: str, error: Exception) -> None:
    telemetry.record_error(span, error)
    log.error("task %s failed: %s", task_id, error)


def consume(consumer, should_stop, model: Model | None = None) -> None:
    from confluent_kafka import KafkaException

    while not should_stop():
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            log.warning("consumer error: %s", message.error())
            continue
        handle(message, model)
        try:
            consumer.commit(message=message, asynchronous=False)
        except KafkaException as error:
            # Usually a rebalance took the partition away mid-task; its new owner runs the task again.
            log.warning("commit failed, task will be redelivered: %s", error)


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    from confluent_kafka import Consumer

    # Export finished spans after 200 ms instead of the SDK's 5 s, so a pod killed mid-task has already sent
    # its poll span. A force_flush() per task would do it too, but it blocks the task for seconds whenever the
    # Collector is down (the SDK ignores its timeout argument, opentelemetry-python #4568).
    os.environ.setdefault("OTEL_BSP_SCHEDULE_DELAY", "200")
    provider = telemetry.setup_tracing()
    consumer = Consumer({
        "bootstrap.servers": messaging.BOOTSTRAP,
        "group.id": messaging.GROUP,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        # How long a hard-killed worker's partitions wait before another pod takes them over: this is
        # most of the recovery time. Kafka's default is 45 s.
        "session.timeout.ms": int(os.environ.get("KAFKA_SESSION_TIMEOUT_MS", "10000")),
    })
    consumer.subscribe([messaging.TOPIC])

    # SIGTERM (kubectl delete pod, a rollout, scale-in): finish the current task, commit, then leave the
    # group so its partitions move to another pod at once. Kubernetes waits 30 s before SIGKILL.
    stopping = []
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stopping.append(True))

    log.info("consuming %s as group %s from %s", messaging.TOPIC, messaging.GROUP, messaging.BOOTSTRAP)
    try:
        consume(consumer, lambda: bool(stopping))
    finally:
        consumer.close()
        if provider is not None:
            provider.shutdown()
    log.info("stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
