"""Retry budgets for read-only discovery operations."""

from __future__ import annotations

import asyncio
import math
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from functools import wraps
from random import uniform
from time import monotonic
from typing import Any, Concatenate, ParamSpec, Protocol, TypeVar

from offering_protocol.directory.transport import (
    HttpRequest,
    HttpResponse,
    Transport,
    _IncompleteResponse,
)


@dataclass(frozen=True, slots=True)
class ReadRetryPolicy:
    """Limits shared by a discovery read. Set max_retries to zero to disable retries."""

    max_retries: int = 3
    max_wait_seconds: float = 30
    timeout_seconds: float | None = None

    def __post_init__(self) -> None:
        if type(self.max_retries) is not int or not 0 <= self.max_retries <= 3:
            raise ValueError("max_retries must be an integer from 0 through 3")
        if not 0 <= self.max_wait_seconds <= 30:
            raise ValueError("max_wait_seconds must be from 0 through 30")
        if self.timeout_seconds is not None and not (
            math.isfinite(self.timeout_seconds) and self.timeout_seconds > 0
        ):
            raise ValueError("timeout_seconds must be finite and positive")


@dataclass(slots=True)
class _Budget:
    policy: ReadRetryPolicy
    started: float
    retries: int = 0
    waited: float = 0


# Child tasks inherit the same mutable budget. Reserve before yielding to another Service.
_current: ContextVar[_Budget | None] = ContextVar("odp_read_budget", default=None)
_sleep = asyncio.sleep


class _Reader(Protocol):
    _retry_policy: ReadRetryPolicy


_R = TypeVar("_R", bound=_Reader)
_P = ParamSpec("_P")
_T = TypeVar("_T")


def read_operation(
    method: Callable[Concatenate[_R, _P], Awaitable[_T]],
) -> Callable[Concatenate[_R, _P], Coroutine[Any, Any, _T]]:
    @wraps(method)
    async def read(self: _R, /, *args: _P.args, **kwargs: _P.kwargs) -> _T:
        parent = _current.get()
        if parent is not None:
            timeout = self._retry_policy.timeout_seconds
            if timeout is not None and self._retry_policy is not parent.policy:
                async with asyncio.timeout(timeout):
                    return await method(self, *args, **kwargs)
            return await method(self, *args, **kwargs)
        async with read_scope(self._retry_policy):
            return await method(self, *args, **kwargs)

    return read


@asynccontextmanager
async def read_scope(policy: ReadRetryPolicy) -> AsyncIterator[None]:
    token = _current.set(_Budget(policy, monotonic()))
    try:
        async with asyncio.timeout(policy.timeout_seconds):
            yield
    finally:
        _current.reset(token)


def _now() -> datetime:
    return datetime.now(UTC)


def _delay(response: HttpResponse, attempt: int) -> float | None:
    values = [v.strip() for k, v in response.headers.items() if k.lower() == "retry-after"]
    if not values:
        return uniform(0, 2**attempt) if response.status == 503 else None
    value = values[0]
    if len(values) > 1:
        return None
    if value.isascii() and value.isdecimal():
        return float(value)
    # The email parser alone accepts trailing junk and comma-joined fields.
    if not re.fullmatch(
        r"(?:[A-Za-z]{3}, \d\d [A-Za-z]{3} \d{4}"
        r"|[A-Za-z]+, \d\d-[A-Za-z]{3}-\d\d) \d\d:\d\d:\d\d GMT"
        r"|[A-Za-z]{3} [A-Za-z]{3} [ \d]\d \d\d:\d\d:\d\d \d{4}",
        value,
    ):
        return None
    try:
        when = parsedate_to_datetime(value).replace(tzinfo=UTC)
    except ValueError:
        return None
    return max(0, (when - _now()).total_seconds())


async def send_read(
    transport: Transport, request: HttpRequest, policy: ReadRetryPolicy
) -> HttpResponse:
    budget = _current.get()
    response = await transport.send(request)
    if budget is None:
        return response
    retries = min(budget.policy.max_retries, policy.max_retries)
    wait = min(budget.policy.max_wait_seconds, policy.max_wait_seconds)
    timeout = budget.policy.timeout_seconds
    if policy.timeout_seconds is not None:
        timeout = min(timeout or math.inf, policy.timeout_seconds)
    while response.status in (429, 503) and budget.retries < retries:
        length = response.headers.get("content-length", "").strip()
        if (
            isinstance(response, _IncompleteResponse)
            or len(response.body) > 16_384
            or (length.isascii() and length.isdecimal() and float(length) > 16_384)
        ):
            break
        delay = _delay(response, budget.retries)
        elapsed = monotonic() - budget.started
        if (
            delay is None
            or delay > wait - budget.waited
            or elapsed + delay > 30
            or (timeout is not None and elapsed + delay >= timeout)
        ):
            break
        budget.retries += 1
        budget.waited += delay
        await _sleep(delay)
        elapsed = monotonic() - budget.started
        if elapsed > 30 or (timeout is not None and elapsed >= timeout):
            break
        response = await transport.send(request)
    return response
