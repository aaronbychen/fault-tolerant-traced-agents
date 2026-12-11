# Seeded failures for the diagnosis experiment. A task message can carry `fault`, and the worker sets it for
# the length of that task, so one burst can mix broken and normal tasks. Each fault breaks one step and leaves
# every span green, which is the silent failure the answer check has to catch and place.
#
#   stale_policy         search_policies reads last year's policies (the step to blame: search_policies)
#   wrong_order          lookup_order returns a wrong delivery date  (the step to blame: lookup_order)
#   model_ignores_tools  the model answers from a made-up rule       (the step to blame: the last model call)
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Literal

Fault = Literal["stale_policy", "wrong_order", "model_ignores_tools"]
FAULTS: tuple[str, ...] = ("stale_policy", "wrong_order", "model_ignores_tools")
# The step a correct diagnosis marks for each fault, by span name prefix: a tool name, or "model".
FAULTY_STEP = {"stale_policy": "search_policies", "wrong_order": "lookup_order", "model_ignores_tools": "model"}

_active: ContextVar[str | None] = ContextVar("ft2_fault", default=None)


def active() -> str | None:
    return _active.get()


@contextmanager
def injected(fault: str | None):
    """Turn a fault on for the code inside the block (one task), or do nothing for None."""
    token = _active.set(fault)
    try:
        yield
    finally:
        _active.reset(token)
