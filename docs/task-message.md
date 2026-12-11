# Task message format

Owner: Tim. Every agent task uses this format, whether it arrives over HTTP (checkpoint 1) or Kafka (checkpoint 2). The burst Job, the Kafka producer and worker, the test tasks and the check all read or write it.

## Body

One JSON object, UTF-8:

```json
{
  "task_id": "refund-1042",
  "question": "Can I return order 1042 after 20 days?",
  "order_id": "1042",
  "expected": {
    "tools": ["search_policies", "lookup_order"],
    "answer_contains": ["14 days", "not eligible"],
    "facts": {"refund_window_days": 14, "delivered_date": "2026-10-24"}
  }
}
```

| Field | Type | Required | Meaning |
|---|---|---|---|
| `task_id` | string, up to 128 chars | yes | Unique per task. Recorded as `ft2.task.id` and `gen_ai.conversation.id` on the agent span, and used as the Kafka message key. A retried or redelivered task keeps its ID. |
| `question` | string, 1 to 2000 chars | yes | The customer's question, sent to the agent as the user message. |
| `order_id` | string or null | no | The order the question is about, when the sender knows it. The agent still reads the order ID from the question text, so this field is informational until the Kafka worker passes it through. |
| `expected` | object | test tasks only | The known answer. Real traffic leaves it out. |
| `fault` | string or null | test tasks only | A seeded failure for this task only: `stale_policy`, `wrong_order` or `model_ignores_tools` (see below). Recorded as `ft2.task.fault` on the `process` span. |

`expected` holds:

| Field | Type | Meaning |
|---|---|---|
| `tools` | string[] | Tools the agent should call, in order. Unit tests compare it with `tools_used`. |
| `answer_contains` | string[] | Phrases the final answer must contain. The worker's check (`ft2_agent/check.py`) reads the task's spans and, when a phrase is missing, adds a red `check answer` span under the step it blames: `search_policies` when no tool returned the phrase, otherwise the last model call. A passing check adds a green `check answer` span under `process`. |
| `facts` | object | Fact name to correct value. When present, the check compares each tool's output with these facts to choose the step to blame (`ft2.check.method = facts`); otherwise it falls back to the phrase heuristic (`phrases`). |
| `faulty_step` | string | Seeded failures only. The step the check should mark: a tool name (`search_policies`, `lookup_order`) or `model` for a model call. This is the ground truth for the diagnosis experiment. `producer --fault` sets it. |

Facts in use:

| Fact | Correct value comes from | Example |
|---|---|---|
| `refund_window_days` | the current refund policy | `14` |
| `delivered_date` | the order | `"2026-10-24"` |
| `express_shipping` | the shipping policy | `"1 to 2 business days"` |

`agent/data/test_tasks.json` holds the test tasks in this format.

## On Kafka

- Topic `agent-tasks`, with at least 4 partitions, since KEDA won't scale workers past the partition count.
- Key: `task_id`. Value: the JSON body.
- Headers: the W3C trace context the producer writes with the OpenTelemetry propagator, `traceparent` and `tracestate` when set, as UTF-8 strings. The worker extracts them and opens its `process` span in that context, and `run_task` runs inside that span, so the task's spans join the producer's trace.
- The worker commits the offset only after the task finishes, so delivery is at least once. If a worker dies mid-task, another pod runs it again with the same `task_id` and `traceparent`, and the retry appears in the same trace. Tools are read-only, so running a task twice is safe.
- Replaying a task (for example after fixing a document) publishes a new message with the same body and a new trace context, plus a span link to the original trace. The fixed run and the broken run then show up as two separate traces.

## Over HTTP

`POST /tasks` takes `question` and an optional `task_id`, and generates the ID when it's missing. It rejects other fields for now.

## Seeded failures (Tim and Richard)

For the Dec 2 demo the failure is set per worker: `POLICY_DIR=/app/data/policies_archive` makes search return last year's refund policy (`scripts/demo-silent-failure.sh`).

The `fault` field seeds a failure into one task, so one burst can mix broken and normal tasks (`ft2_agent/faults.py`). Each breaks one step and leaves every span green:

| `fault` | What breaks | Step to blame |
|---|---|---|
| `stale_policy` | `search_policies` reads `policies_archive` (last year's refund policy) | `search_policies` |
| `wrong_order` | `lookup_order` returns a delivery date 21 days off | `lookup_order` |
| `model_ignores_tools` | the stub answers from a made-up 30-day / 3-to-5-day rule | `model` |

`python -m ft2_agent.diagnosis` runs every fault on every test task in-process and scores the check. On the three test tasks: no false alarms on clean runs, 8 of 8 seeded faults caught once the delivery date is one of the expected phrases (6 of 8 with the original phrases, since the verdict doesn't depend on the date), and the right step blamed by the fact comparison in 8 of 8 against 6 of 8 for the phrase heuristic, which blames search for any fact no tool returned.
