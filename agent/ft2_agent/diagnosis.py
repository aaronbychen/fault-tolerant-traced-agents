# Diagnosis experiment: seed each fault into each test task, run the agent, and score the answer check.
# For every run it asks two questions: was the wrong answer caught, and did the check mark the right step?
# It scores both blame methods in check.py, the phrase heuristic and the fact comparison, on the same spans.
#
#   python -m ft2_agent.diagnosis [--out results.csv]
#   python -m ft2_agent.diagnosis --model real          # the real model from LLM_API_KEY / LLM_MODEL / LLM_BASE_URL
#
# Runs in-process with an in-memory span exporter, so it needs no cluster. With the stub model it gives the same
# result every time. With the real model, model_ignores_tools is skipped (it only exists in the stub), and the
# clean runs show whether real answers still contain the expected phrases. The same faults run on the cluster
# with `python -m ft2_agent.producer --fault NAME`.
import argparse
import csv
import json
import os
import sys

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider

from . import check, faults, telemetry
from .agent import run_task
from .llm import ChatCompletionsModel, StubModel
from .producer import TEST_TASKS


def _phrases(expected: dict) -> list[str]:
    """The known answer's phrases plus the order's delivery date, which the original phrases don't cover."""
    phrases = list(expected.get("answer_contains", []))
    date = expected.get("facts", {}).get("delivered_date")
    return phrases + [date] if date else phrases


def _step(span) -> str | None:
    if span is None:
        return None
    if span.attributes.get("gen_ai.operation.name") == "chat":
        return "model"
    return span.attributes.get("gen_ai.tool.name")


def run_case(task: dict, fault: str | None, model=None) -> dict:
    expected = task["expected"]
    span = trace.get_tracer(telemetry.TRACER_NAME).start_span("diagnosis case")
    with trace.use_span(span, end_on_exit=True):
        with check.recording(span.get_span_context().trace_id) as spans, faults.injected(fault):
            result = run_task(task["task_id"], task["question"], model=model or StubModel(0, 0))
    answer = result.answer.lower()
    missing_original = [p for p in expected["answer_contains"] if p.lower() not in answer]
    missing = [p for p in _phrases(expected) if p.lower() not in answer]
    row = {
        "task_id": task["task_id"], "fault": fault or "none",
        "true_step": faults.FAULTY_STEP.get(fault, "-"),
        "caught_by_original_phrases": bool(missing_original), "caught": bool(missing),
    }
    for method, blame in [("phrases", check.blame_by_phrases), ("facts", None)]:
        if not missing:
            row[f"{method}_blamed"] = "-"
            continue
        blamed, _ = (blame(missing, spans) if blame else check.blame_by_facts(expected["facts"], missing, spans))
        row[f"{method}_blamed"] = _step(blamed) or "unknown"
    row["answer"] = result.answer
    return row


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Score the answer check on seeded faults.")
    parser.add_argument("--out", help="also write the rows to this CSV file")
    parser.add_argument("--model", choices=("stub", "real"), default="stub")
    args = parser.parse_args(argv)
    model = ChatCompletionsModel.from_env() if args.model == "real" else None
    seeded_faults = faults.FAULTS if args.model == "stub" else tuple(f for f in faults.FAULTS if f != "model_ignores_tools")

    os.environ["OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT"] = "true"  # the check reads tool results
    if not isinstance(trace.get_tracer_provider(), TracerProvider):
        trace.set_tracer_provider(TracerProvider())  # spans are only read in memory, never exported

    tasks = json.loads(TEST_TASKS.read_text(encoding="utf-8"))
    rows = []
    for task in tasks:
        for fault in (None, *seeded_faults):
            if fault == "wrong_order" and not task["expected"].get("facts", {}).get("delivered_date"):
                continue  # nothing to corrupt: the order has not been delivered
            rows.append(run_case(task, fault, model))

    columns = [c for c in rows[0] if c != "answer"]
    print("  ".join(f"{c:>26}" if i > 1 else f"{c:<19}" for i, c in enumerate(columns)))
    for row in rows:
        print("  ".join(f"{str(row[c]):>26}" if i > 1 else f"{str(row[c]):<19}" for i, c in enumerate(columns)))

    seeded = [r for r in rows if r["fault"] != "none"]
    clean = [r for r in rows if r["fault"] == "none"]
    print()
    if args.model == "real":
        for row in clean:
            print(f"clean answer, {row['task_id']}: {row['answer']}")
    print(f"false alarms on clean runs: {sum(r['caught'] for r in clean)} of {len(clean)}")
    print(f"seeded faults caught by the original phrases: {sum(r['caught_by_original_phrases'] for r in seeded)} "
          f"of {len(seeded)}, with the delivery date added: {sum(r['caught'] for r in seeded)} of {len(seeded)}")
    for method in ("phrases", "facts"):
        right = sum(r[f"{method}_blamed"] == r["true_step"] for r in seeded)
        print(f"right step blamed by {method}: {right} of {len(seeded)}")

    if args.out:
        with open(args.out, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        print(f"wrote {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
