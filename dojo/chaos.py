"""Fault injection, so you can watch the pipeline fail on purpose.

    DOJO_FAIL=fct_orders:2      task fct_orders raises on its first 2 attempts (flaky dependency)
    DOJO_CRASH_AT=stage_orders  task crashes halfway through its writes (power cut, OOM kill)
"""

from __future__ import annotations

import os

_attempts: dict[str, int] = {}


class InjectedFailure(RuntimeError):
    pass


def maybe_fail(task: str) -> None:
    spec = os.environ.get("DOJO_FAIL", "")
    for part in filter(None, spec.split(",")):
        name, _, times = part.partition(":")
        if name == task:
            _attempts[task] = _attempts.get(task, 0) + 1
            if _attempts[task] <= int(times or 1):
                raise InjectedFailure(f"injected failure in {task} (attempt {_attempts[task]})")


def maybe_crash(task: str, done: int, total: int) -> None:
    if os.environ.get("DOJO_CRASH_AT") == task and total and done == total // 2:
        raise InjectedFailure(f"injected crash in {task} after {done} of {total} writes")
