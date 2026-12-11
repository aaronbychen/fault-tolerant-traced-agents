# Publishes tasks to Kafka, one trace per task: the send span's context rides along in the message
# headers, and the worker continues that trace.
#
#   python -m ft2_agent.producer                   # the test tasks in data/test_tasks.json, once
#   python -m ft2_agent.producer --count 50        # 50 tasks cycled from that file, each with its own task_id
#   python -m ft2_agent.producer --replay ID       # send task ID again, in a new trace linked to the original
#   python -m ft2_agent.producer --fault wrong_order   # the test tasks with a seeded fault (ft2_agent/faults.py)
import argparse
import json
import sys
from pathlib import Path
from uuid import uuid4

from opentelemetry import propagate, trace
from opentelemetry.trace import Link, SpanKind

from . import faults, messaging, telemetry

TEST_TASKS = Path(__file__).resolve().parent.parent / "data" / "test_tasks.json"


def load_tasks(path: Path, count: int | None) -> list[dict]:
    tasks = [messaging.TaskMessage(**task).model_dump(exclude_none=True) for task in json.loads(path.read_text())]
    if count is None:
        return tasks
    run = uuid4().hex[:6]
    # task_id must be unique per task, so copies get a run prefix and an index.
    return [{**tasks[i % len(tasks)], "task_id": f"{tasks[i % len(tasks)]['task_id']}-{run}-{i}"} for i in range(count)]


def with_fault(tasks: list[dict], fault: str) -> list[dict]:
    """Seed a fault into each task and record the step a correct diagnosis should mark."""
    return [{**task, "fault": fault, "expected": {**task.get("expected", {}), "faulty_step": faults.FAULTY_STEP[fault]}}
            for task in tasks]


def send_tasks(producer, tasks: list[dict], on_delivery=None, links=()) -> list[tuple[str, str]]:
    sent = []
    for task in tasks:
        attributes = messaging.span_attributes("send", task["task_id"])
        with telemetry.tracer().start_as_current_span(
            f"send {messaging.TOPIC}", kind=SpanKind.PRODUCER, attributes=attributes, links=links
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


def find_message(consumer, task_id: str):
    """The first message on the topic keyed task_id, or None. One key always lands on one partition, in order,
    so the first match is the original, not an earlier replay."""
    from confluent_kafka import OFFSET_BEGINNING, KafkaError, KafkaException, TopicPartition

    partitions = consumer.list_topics(messaging.TOPIC, timeout=10).topics[messaging.TOPIC].partitions
    consumer.assign([TopicPartition(messaging.TOPIC, p, OFFSET_BEGINNING) for p in partitions])
    at_end = set()
    while len(at_end) < len(partitions):
        message = consumer.poll(10.0)
        if message is None:
            return None
        if message.error():
            if message.error().code() != KafkaError._PARTITION_EOF:
                raise KafkaException(message.error())
            at_end.add(message.partition())
        elif message.key() == task_id.encode():
            return message
    return None


def replay_links(message) -> list[Link]:
    """A link to the trace the message was first sent in, so Tempo can jump from the replay to the original."""
    original = trace.get_current_span(propagate.extract(messaging.from_headers(message.headers()))).get_span_context()
    return [Link(original)] if original.is_valid else []


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Publish agent tasks to Kafka.")
    parser.add_argument("--file", type=Path, default=TEST_TASKS)
    parser.add_argument("--count", type=int, help="publish this many tasks, cycling through the file")
    parser.add_argument("--replay", metavar="TASK_ID", help="send this task again from the topic, in a new trace")
    parser.add_argument("--fault", choices=faults.FAULTS, help="seed this fault into every task sent")
    args = parser.parse_args(argv)

    from confluent_kafka import Consumer, Producer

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

    links = ()
    if args.replay:
        consumer = Consumer({"bootstrap.servers": messaging.BOOTSTRAP, "group.id": "ft2-replay",
                             "enable.auto.commit": False, "enable.partition.eof": True})
        try:
            message = find_message(consumer, args.replay)
        finally:
            consumer.close()
        if message is None:
            print(f"no message with task_id {args.replay!r} on {messaging.TOPIC}", file=sys.stderr)
            return 1
        tasks, links = [json.loads(message.value())], replay_links(message)
    else:
        tasks = load_tasks(args.file, args.count)
        if args.fault:
            tasks = with_fault(tasks, args.fault)

    for task_id, trace_id in send_tasks(producer, tasks, report, links):
        print(f"{task_id}\t{trace_id}")
    unsent = producer.flush(30)
    if provider is not None:
        provider.shutdown()
    if unsent:
        print(f"{unsent} messages were still queued after 30 s", file=sys.stderr)
    return 1 if unsent or failed else 0


if __name__ == "__main__":
    sys.exit(main())
