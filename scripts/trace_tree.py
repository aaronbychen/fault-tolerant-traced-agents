# Prints a Tempo trace (JSON on stdin) as a span tree, with the pod behind each span and the check's verdict.
# Used by the demo scripts, run inside the agent pod. Arguments like "poll agent-tasks=2" are conditions:
# it exits 1 without printing until the trace has at least that many spans of that name.
import base64
import json
import sys

data = json.load(sys.stdin)
spans = []
for batch in data.get("batches") or data.get("resourceSpans") or []:
    resource = {a["key"]: a["value"].get("stringValue") for a in batch["resource"]["attributes"]}
    for scope in batch.get("scopeSpans") or batch.get("instrumentationLibrarySpans") or []:
        for span in scope["spans"]:
            span["who"] = resource.get("k8s.pod.name") or resource.get("service.name")
            span["attrs"] = {a["key"]: a["value"] for a in span.get("attributes", [])}
            spans.append(span)

for condition in sys.argv[1:]:
    name, _, count = condition.rpartition("=")
    if sum(span["name"] == name for span in spans) < int(count):
        sys.exit(1)


def values(span, key):
    value = span["attrs"].get(key, {})
    return [v.get("stringValue") for v in value.get("arrayValue", {}).get("values", [])] or [value.get("stringValue")]


def note(span):
    status = span.get("status", {})
    if status.get("code") in (2, "STATUS_CODE_ERROR"):
        return "  <-- RED: " + status.get("message", "")
    if span["name"].startswith("execute_tool search"):
        return "  returned " + ", ".join(f"{d} v{v}" for d, v in zip(values(span, "ft2.policy.doc_ids"), values(span, "ft2.policy.versions")))
    if span["name"] == "check answer":
        return "  passed"
    return ""


by_id = {span["spanId"]: span for span in spans}
children = {}
for span in spans:
    children.setdefault(span.get("parentSpanId") if span.get("parentSpanId") in by_id else None, []).append(span)


def show(parent, depth):
    for span in sorted(children.get(parent, []), key=lambda s: int(s["startTimeUnixNano"])):
        ms = (int(span["endTimeUnixNano"]) - int(span["startTimeUnixNano"])) / 1e6
        print("  %-36s %-26s %8.1f ms%s" % ("  " * depth + span["name"], span["who"], ms, note(span)))
        show(span["spanId"], depth + 1)


show(None, 0)
if len(children.get(None, [])) > 1:
    print("\nTop-level spans other than send come from a killed pod: their parent span never ended.")
for span in spans:
    if span.get("links"):
        trace_id = span["links"][0]["traceId"]  # Tempo returns IDs in base64
        print("\nLinked to the original trace %s" % (trace_id if len(trace_id) == 32 else base64.b64decode(trace_id).hex()))
