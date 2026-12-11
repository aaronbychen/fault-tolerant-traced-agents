# What the Kafka producer and worker share: settings, the task message (docs/task-message.md),
# and the messaging span attributes from the OpenTelemetry messaging conventions.
import os
from typing import Literal

from pydantic import BaseModel, Field

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "agent-tasks")
GROUP = os.environ.get("KAFKA_GROUP_ID", "agent-workers")


class TaskMessage(BaseModel):
    # Unknown fields are ignored, not rejected, so a producer can add one (e.g. a seeded-failure flag)
    # without every running worker dead-ending its messages.
    task_id: str = Field(min_length=1, max_length=128)
    question: str = Field(min_length=1, max_length=2000)
    order_id: str | None = None
    expected: dict | None = None
    # Seeded failure for the diagnosis experiment (ft2_agent/faults.py). Test tasks only.
    fault: Literal["stale_policy", "wrong_order", "model_ignores_tools"] | None = None


def to_headers(carrier: dict[str, str]) -> list[tuple[str, bytes]]:
    return [(key, value.encode()) for key, value in carrier.items()]


def from_headers(headers) -> dict[str, str]:
    # Kafka allows repeated or valueless headers; the propagator wants one string per key.
    return {key: value.decode(errors="replace") for key, value in headers or [] if value is not None}


def span_attributes(operation: str, task_id: str | None, partition: int | None = None, offset: int | None = None) -> dict:
    attributes = {
        "messaging.system": "kafka",
        "messaging.destination.name": TOPIC,
        "messaging.operation.type": "receive" if operation == "poll" else operation,
        "messaging.operation.name": operation,
    }
    if task_id is not None:
        attributes["messaging.kafka.message.key"] = task_id
        attributes["ft2.task.id"] = task_id
    if operation != "send":
        attributes["messaging.consumer.group.name"] = GROUP
    if partition is not None:
        attributes["messaging.destination.partition.id"] = str(partition)
    if offset is not None:
        attributes["messaging.kafka.offset"] = offset
    return attributes
