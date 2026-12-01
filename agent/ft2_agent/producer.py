# Publishes tasks to Kafka, one trace per task: the send span's context rides along in the message
# headers, and the worker continues that trace.
#
#   python -m ft2_agent.producer                   # the test tasks in data/test_tasks.json, once
#   python -m ft2_agent.producer --count 50        # 50 tasks cycled from that file, each with its own task_id
import argparse
import json
import sys
from pathlib import Path
from uuid import uuid4

from opentelemetry import propagate
from opentelemetry.trace import SpanKind

from . import messaging, telemetry

TEST_TASKS = Path(__file__).resolve().parent.parent / "data" / "test_tasks.json"


def load_tasks(path: Path, count: int | None) -> list[dict]:
    tasks = [messaging.TaskMessage(**task).model_dump(exclude_none=True) for task in json.loads(path.read_text())]
    if count is None:
        return tasks
    run = uuid4().hex[:6]
    # task_id must be unique per task, so copies get a run prefix and an index.
    return [{**tasks[i % len(tasks)], "task_id": f"{tasks[i % len(tasks)]['task_id']}-{run}-{i}"} for i in range(count)]


def send_tasks(producer, tasks: list[dict], on_delivery=None) -> list[tuple[str, str]]:
    sent = []
    for task in tasks:
        attributes = messaging.span_attributes("send", task["task_id"])
        with telemetry.tracer().start_as_current_span(
            f"send {messaging.TOPIC}", kind=SpanKind.PRODUCER, attributes=attributes
        ) as span:
            carrier: dict[str, str] = {}
            propagate.inject(carrier)
            producer.produce(
                messaging.TOPIC,
                key=task["task_id"],
                value=json.dumps(task),
                headers=messaging.to_headers(carrier),
                on_delivery=on_delivery,
            )
            producer.poll(0)  # serve delivery callbacks
        sent.append((task["task_id"], telemetry.trace_id_hex(span)))
    return sent


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Publish agent tasks to Kafka.")
    parser.add_argument("--file", type=Path, default=TEST_TASKS)
    parser.add_argument("--count", type=int, help="publish this many tasks, cycling through the file")
    args = parser.parse_args(argv)

    from confluent_kafka import Producer

    provider = telemetry.setup_tracing()
    if provider is None:
        print("OTEL_EXPORTER_OTLP_ENDPOINT is not set: tasks go out untraced, and each worker starts its own trace",
              file=sys.stderr)
    producer = Producer({"bootstrap.servers": messaging.BOOTSTRAP})
    failed = []

    def report(error, message):
        if error is not None:
            failed.append(message.key())
            print(f"delivery failed for {message.key()!r}: {error}", file=sys.stderr)

    for task_id, trace_id in send_tasks(producer, load_tasks(args.file, args.count), report):
        print(f"{task_id}\t{trace_id}")
    unsent = producer.flush(30)
    if provider is not None:
        provider.shutdown()
    if unsent:
        print(f"{unsent} messages were still queued after 30 s", file=sys.stderr)
    return 1 if unsent or failed else 0


if __name__ == "__main__":
    sys.exit(main())
