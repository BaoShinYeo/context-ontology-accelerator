# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Amazon States Language retry and catch semantics for Temporal workflows.

The pipelines were written against Step Functions, whose ``Retry`` and ``Catch``
fields differ from a Temporal ``RetryPolicy``: a state can carry several
retriers, each matching its own error names with its own interval, backoff and
attempt budget, and the first matching retrier decides (a later one is never
consulted, even when the first is exhausted). Activities therefore run with a
single attempt and :func:`run_step` replays the state's retriers with durable
workflow timers, so every interval and attempt count matches the state machine.

Errors carry their Step Functions name in ``ApplicationError.type`` (the Python
exception class name for a handler, as Lambda reports it), so a catch reads
``$.error`` exactly as the state machine did.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    FailureError,
    is_cancelled_exception,
)
from temporalio.exceptions import (
    TimeoutError as ActivityTimeoutError,
)

STATES_ALL = "States.ALL"
STATES_TASK_FAILED = "States.TaskFailed"
STATES_TIMEOUT = "States.Timeout"
STATES_RUNTIME = "States.Runtime"
CONDITIONAL_CHECK_FAILED = "DynamoDB.ConditionalCheckFailedException"
# Stands in for ECS.ServiceException / ECS.AmazonECSException: the container
# task could not be launched or monitored (API error, quota, scheduling).
JOB_LAUNCH_ERROR = "Job.LaunchError"

# Every attempt is driven by run_step; Temporal itself never retries a step.
SINGLE_ATTEMPT = RetryPolicy(maximum_attempts=1)


@dataclass(frozen=True)
class Retrier:
    """One ASL ``Retry`` entry. ``max_attempts`` counts retries, not the first try."""

    errors: tuple[str, ...] = (STATES_ALL,)
    interval: timedelta = timedelta(seconds=1)
    max_attempts: int = 3
    backoff_rate: float = 2.0

    def matches(self, error: str) -> bool:
        """Whether this retrier handles ``error`` (ASL wildcard rules)."""
        return any(_error_matches(pattern, error) for pattern in self.errors)

    def delay(self, retry_index: int) -> timedelta:
        """Wait before retry number ``retry_index`` (0-based)."""
        return self.interval * (self.backoff_rate**retry_index)


def _error_matches(pattern: str, error: str) -> bool:
    if pattern == STATES_ALL:
        return error != STATES_RUNTIME
    if pattern == STATES_TASK_FAILED:
        return error not in (STATES_TIMEOUT, STATES_RUNTIME)
    return pattern == error


def catches(error: str, errors: Sequence[str] = (STATES_ALL,)) -> bool:
    """Whether a ``Catch`` on ``errors`` handles ``error``."""
    return any(_error_matches(pattern, error) for pattern in errors)


class StateError(ApplicationError):
    """A task failure as Step Functions reports it: ``{"Error": ..., "Cause": ...}``."""

    def __init__(self, error: str, cause: str) -> None:
        """Create a failure named ``error`` with the human-readable ``cause``."""
        super().__init__(cause, type=error, non_retryable=True)

    @property
    def error(self) -> str:
        """The Step Functions error name."""
        return self.type or STATES_TASK_FAILED

    @property
    def reason(self) -> str:
        """The Step Functions error cause (``Cause``)."""
        return self.message

    def to_state(self) -> dict[str, str]:
        """The ``$.error`` object a ``Catch`` with ``ResultPath: $.error`` writes."""
        return {"Error": self.error, "Cause": self.reason}


def state_error_from(exc: BaseException) -> StateError:
    """Name a failure the way Step Functions would have named it."""
    if isinstance(exc, StateError):
        return exc
    inner: BaseException | None = exc.cause if isinstance(exc, ActivityError) else exc
    if isinstance(inner, ActivityTimeoutError):
        return StateError(STATES_TIMEOUT, f"Task timed out ({inner.type.name if inner.type else 'unknown'})")
    if isinstance(inner, ApplicationError):
        return StateError(inner.type or STATES_TASK_FAILED, inner.message)
    if isinstance(inner, FailureError):
        return StateError(STATES_TASK_FAILED, inner.message)
    return StateError(STATES_TASK_FAILED, str(exc))


async def run_step[T](attempt: Callable[[int], Awaitable[T]], retriers: Sequence[Retrier] = ()) -> T:
    """Run one task state with its ASL retriers; raise :class:`StateError` once they give up.

    ``attempt`` receives the 0-based attempt number, so a step that launches
    external work can name each attempt distinctly. Cancellation is never
    retried or converted: it propagates so the execution ends ``ABORTED``.
    """
    used = [0] * len(retriers)
    number = 0
    while True:
        try:
            return await attempt(number)
        except (ActivityError, ApplicationError) as exc:
            if is_cancelled_exception(exc) or isinstance(exc, StatesRuntimeError):
                raise
            error = state_error_from(exc)
            index = next((i for i, r in enumerate(retriers) if r.matches(error.error)), None)
            if index is None or used[index] >= retriers[index].max_attempts:
                raise error from exc
            delay = retriers[index].delay(used[index])
        used[index] += 1
        number += 1
        workflow.logger.info("retrying state after %s (attempt %d, wait %s)", error.error, number, delay)
        await workflow.sleep(delay)


class StatesRuntimeError(ApplicationError):
    """``States.Runtime``: a path the state reads is absent. No ``Catch`` handles it."""

    def __init__(self, cause: str) -> None:
        """Create the uncatchable runtime failure."""
        super().__init__(cause, type=STATES_RUNTIME, non_retryable=True)


def string_at(state: Mapping[str, Any], path: str) -> str:
    """Resolve a ``$.a.b`` JsonPath to a string, as ``JsonPath.stringAt`` does."""
    node: Any = state
    for part in path.removeprefix("$.").split("."):
        if not isinstance(node, Mapping) or part not in node:
            raise StatesRuntimeError(f"The JSONPath '{path}' could not be found in the input")
        node = node[part]
    if node is None or isinstance(node, Mapping | list):
        raise StatesRuntimeError(f"The JSONPath '{path}' does not resolve to a string")
    if isinstance(node, bool):
        return str(node).lower()
    return str(node)


def number_at(state: Mapping[str, Any], path: str) -> int | float:
    """Resolve a ``$.a.b`` JsonPath to a number, as ``JsonPath.numberAt`` does."""
    node: Any = state
    for part in path.removeprefix("$.").split("."):
        if not isinstance(node, Mapping) or part not in node:
            raise StatesRuntimeError(f"The JSONPath '{path}' could not be found in the input")
        node = node[part]
    if isinstance(node, bool) or not isinstance(node, int | float):
        raise StatesRuntimeError(f"The JSONPath '{path}' does not resolve to a number")
    number: int | float = node
    return number


def worst_case_seconds(attempt: timedelta, retries: Sequence[Retrier], start_only: Sequence[Retrier] = ()) -> float:
    """Longest a state can run: every attempt at its timeout plus every retry wait.

    Mirrors ``worstCaseSeconds`` in the CDK run-cleanup construct, which derives
    the state machine timeout from its states.
    """

    def total(retrier: Retrier, per_attempt: float) -> float:
        return sum(retrier.delay(i).total_seconds() + per_attempt for i in range(retrier.max_attempts))

    seconds = attempt.total_seconds()
    return seconds + sum(total(r, seconds) for r in retries) + sum(total(r, 0) for r in start_only)


TERMINAL_SUCCEEDED = "SUCCEEDED"
TERMINAL_FAILED = "FAILED"
TERMINAL_TIMED_OUT = "TIMED_OUT"
TERMINAL_ABORTED = "ABORTED"

TerminalHook = Callable[[str, StateError | None], Awaitable[None]]


async def run_execution[T](
    body: Callable[[], Awaitable[T]],
    *,
    timeout: timedelta,
    on_terminal: TerminalHook | None = None,
    terminal_statuses: frozenset[str] = frozenset(),
) -> T:
    """Run a whole state machine body under its execution timeout.

    Step Functions reports execution-level outcomes (timeout, stop, uncaught
    failure) as EventBridge status-change events that the reapers consume. In
    Temporal the workflow observes those outcomes itself, so ``on_terminal``
    runs in-workflow for each status in ``terminal_statuses`` and the original
    outcome is then re-raised unchanged.
    """

    async def hook(status: str, error: StateError | None) -> None:
        if on_terminal is not None and status in terminal_statuses:
            await on_terminal(status, error)

    try:
        result = await asyncio.wait_for(body(), timeout.total_seconds())
    except TimeoutError:
        error = StateError(STATES_TIMEOUT, f"Execution timed out after {timeout}")
        await hook(TERMINAL_TIMED_OUT, error)
        raise error from None
    except asyncio.CancelledError:
        await hook(TERMINAL_ABORTED, None)
        raise
    except FailureError as exc:
        if is_cancelled_exception(exc):
            await hook(TERMINAL_ABORTED, None)
            raise
        await hook(TERMINAL_FAILED, state_error_from(exc))
        raise
    await hook(TERMINAL_SUCCEEDED, None)
    return result
