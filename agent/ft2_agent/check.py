# The answer check. For a task whose message carries a known answer (`expected`), it reads the spans the
# task just produced, and if the answer is wrong it adds a red `check answer` span under the step that went
# wrong, in the same trace. A wrong answer with every step reporting success is the "silent failure" it exists for.
import json
from contextlib import contextmanager

from opentelemetry import trace
from opentelemetry.sdk.trace import SpanProcessor
from opentelemetry.trace import NonRecordingSpan, Status, StatusCode

from . import telemetry

# The step that brings policy facts into the task. A fact the answer needs that no tool returned is blamed on it.
RETRIEVAL_TOOL = "search_policies"

# For the fact comparison: which tool should return each known fact, and the text that shows it did.
FACT_SOURCES = {
    "delivered_date": ("lookup_order", lambda value: str(value)),
    "refund_window_days": ("search_policies", lambda value: f"within {value} days"),
    "express_shipping": ("search_policies", lambda value: str(value)),
}


class _Recorder(SpanProcessor):
    def __init__(self):
        self.trace_id, self.spans = None, []

    def on_end(self, span):
        if span.context.trace_id == self.trace_id:
            self.spans.append(span)


_recorder: _Recorder | None = None


@contextmanager
def recording(trace_id: int):
    """Collect the spans this process finishes in trace_id, for check() to read. One task at a time."""
    global _recorder
    provider = trace.get_tracer_provider()
    if _recorder is None and hasattr(provider, "add_span_processor"):
        _recorder = _Recorder()
        provider.add_span_processor(_recorder)
    if _recorder is None:  # tracing is off, so there is no trace to read or mark
        yield []
        return
    _recorder.trace_id, _recorder.spans = trace_id, []
    try:
        yield _recorder.spans
    finally:
        _recorder.trace_id = None


def check(answer: str, expected: dict, spans: list, process_span) -> bool:
    """Mark the trace with the check's verdict. Returns True when the answer has every expected phrase."""
    missing = [phrase for phrase in expected.get("answer_contains", []) if phrase.lower() not in answer.lower()]
    process_span.set_attribute("ft2.check.result", "fail" if missing else "pass")
    if not missing:
        _mark(process_span.get_span_context(), answer, expected, missing, None)
        return True
    blamed, reason, method = blame(missing, expected, spans)
    parent = blamed.context if blamed is not None else process_span.get_span_context()
    _mark(parent, answer, expected, missing, reason, blamed.name if blamed is not None else None, method)
    return False


def blame(missing: list[str], expected: dict, spans: list):
    """(span to blame or None, reason, method). Compares each tool's output with the task's known facts when it
    has them, and falls back to the phrase heuristic otherwise."""
    if expected.get("facts") and _tools(spans) and all("gen_ai.tool.call.result" in s.attributes for s in _tools(spans)):
        blamed, reason = blame_by_facts(expected["facts"], missing, spans)
        return blamed, reason, "facts"
    blamed, reason = blame_by_phrases(missing, spans)
    return blamed, reason, "phrases"


def _tools(spans: list) -> list:
    return sorted((s for s in spans if s.attributes.get("gen_ai.operation.name") == "execute_tool"),
                  key=lambda s: s.start_time)


def _last_chat(spans: list):
    chats = sorted((s for s in spans if s.attributes.get("gen_ai.operation.name") == "chat"), key=lambda s: s.start_time)
    return chats[-1] if chats else None


def blame_by_facts(facts: dict, missing: list[str], spans: list):
    """The first tool whose output lacks a fact it should have returned. If every tool returned its facts,
    the model answered against its evidence, so the last model call is blamed."""
    for tool in _tools(spans):
        returned = json.dumps(tool.attributes["gen_ai.tool.call.result"], default=str)
        for name, value in facts.items():
            source, evidence = FACT_SOURCES.get(name, (None, None))
            if source == tool.attributes.get("gen_ai.tool.name") and evidence(value) not in returned:
                if source == RETRIEVAL_TOOL:
                    return tool, f"search returned {_docs(tool)}, which never says '{evidence(value)}'"
                return tool, f"{source} returned {name} other than {value}"
    return _last_chat(spans), f"every tool returned the known facts, but the answer lacks {missing}"


def blame_by_phrases(missing: list[str], spans: list):
    """The first step that contradicts the known answer, and why. (None, reason) when it can't tell."""
    tools = _tools(spans)
    if any("gen_ai.tool.call.result" not in s.attributes for s in tools):
        return None, f"answer lacks {missing}; turn on content capture to see which step is wrong"
    returned = " ".join(json.dumps(s.attributes["gen_ai.tool.call.result"], default=str) for s in tools).lower()
    never_returned = [phrase for phrase in missing if phrase.lower() not in returned]
    if never_returned:
        search = next((s for s in tools if s.attributes.get("gen_ai.tool.name") == RETRIEVAL_TOOL), None)
        if search is None:
            return None, f"answer lacks {never_returned}, and the agent never searched the policies"
        return search, f"search returned {_docs(search)}, which never says {never_returned}"
    # Every fact was in what the tools returned, so the model answered against its evidence.
    return _last_chat(spans), f"the tools returned {missing}, but the answer does not say it"


def _docs(search) -> str:
    docs = ", ".join(f"{doc} (version {version}, effective {date})" for doc, version, date in zip(
        search.attributes.get("ft2.policy.doc_ids", ()), search.attributes.get("ft2.policy.versions", ()),
        search.attributes.get("ft2.policy.effective_dates", ())))
    return docs or "nothing"


def _mark(parent, answer: str, expected: dict, missing: list[str], reason: str | None, blamed: str | None = None,
          method: str | None = None):
    attributes = {
        "ft2.check.result": "fail" if missing else "pass",
        "ft2.check.expected": expected.get("answer_contains", []),
        "ft2.check.missing": missing,
        "ft2.check.answer": answer,
    }
    if blamed:
        attributes["ft2.check.blamed_step"] = blamed
    if method:
        attributes["ft2.check.method"] = method
    context = trace.set_span_in_context(NonRecordingSpan(parent))
    with telemetry.tracer().start_as_current_span("check answer", context=context, attributes=attributes) as span:
        if missing:
            span.set_status(Status(StatusCode.ERROR, reason))
