import asyncio
from datetime import UTC, datetime

import pytest

from helpers import SERVICE_DOCUMENT, QueueTransport, response
from offering_protocol.agent import ReadRetryPolicy, ServiceClient, ServiceRequestError
from offering_protocol.core import OfferingSearchRequest
from offering_protocol.directory import (
    DirectoryClient,
    DirectoryRequestError,
    HttpRequest,
    HttpResponse,
    SearchRequest,
    retry,
)

pytestmark = pytest.mark.asyncio
ORIGIN = "https://one.example"
SEARCH = SERVICE_DOCUMENT.replace(
    '"name":"list-offerings"}',
    '"name":"list-offerings"},{"authentication":"not-required","name":"search-offerings"}',
)


@pytest.fixture
def waits(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    delays: list[float] = []

    async def sleep(delay: float) -> None:
        delays.append(delay)
        await asyncio.sleep(0)

    monkeypatch.setattr(retry, "_sleep", sleep)
    monkeypatch.setattr(retry, "monotonic", lambda: sum(delays))
    monkeypatch.setattr(retry, "_now", lambda: datetime(2026, 12, 16, tzinfo=UTC))
    monkeypatch.setattr(retry, "uniform", lambda low, high: high / 2)
    return delays


def busy(status: int = 503, delay: str | None = "0") -> HttpResponse:
    return response("", status=status, headers={} if delay is None else {"Retry-After": delay})


@pytest.mark.parametrize(
    "status,delay",
    [
        (401, "0"),
        (402, "0"),
        (403, "0"),
        (410, "0"),
        (422, "0"),
        (500, "0"),
        (429, None),
        (503, "60"),
        (429, "31"),
        (429, "9" * 5000),
        (503, "oops"),
        (503, "-1"),
        (429, "1, 2"),
        (503, "Wed, 99 Dec 2026 00:00:00 GMT"),
    ],
)
async def test_no_retry(status: int, delay: str | None, waits: list[float]) -> None:
    transport = QueueTransport(busy(status, delay))
    with pytest.raises(ServiceRequestError) as exc:
        await ServiceClient(ORIGIN, transport=transport).inspect()
    assert exc.value.status == status
    assert len(transport.requests) == 1 and not waits


@pytest.mark.parametrize(
    "delay,seconds",
    [
        ("0", 0),
        ("30", 30),
        ("Wed, 16 Dec 2026 00:00:03 GMT", 3),
        ("Tuesday, 15-Dec-26 23:59:59 GMT", 0),
        ("Wed Dec 16 00:00:02 2026", 2),
    ],
)
async def test_recover(delay: str, seconds: int, waits: list[float]) -> None:
    transport = QueueTransport(busy(429, delay), response(SERVICE_DOCUMENT))
    await ServiceClient(ORIGIN, transport=transport).inspect()
    assert waits == [seconds]
    assert len(transport.requests) == 2 and transport.requests[0] == transport.requests[1]


async def test_missing_503_delay_and_reset(waits: list[float]) -> None:
    transport = QueueTransport(
        *[busy(503, None) for _ in range(4)], busy(), response(SERVICE_DOCUMENT)
    )
    client = ServiceClient(ORIGIN, transport=transport)
    with pytest.raises(ServiceRequestError) as exc:
        await client.inspect()
    assert exc.value.status == 503 and waits == [0.5, 1, 2] and len(transport.requests) == 4
    await client.inspect()
    assert waits[-1] == 0 and len(transport.requests) == 6


async def test_nested_budget(waits: list[float]) -> None:
    transport = QueueTransport(
        busy(),
        response(SEARCH),
        busy(429, "1"),
        response("", status=307, headers={"location": "/result"}),
        busy(),
        response('{"items":[],"odp_version":"1.0","next":"/next"}'),
        busy(),
    )
    with pytest.raises(ServiceRequestError) as exc:
        await ServiceClient(ORIGIN, transport=transport).search_all_offerings(
            OfferingSearchRequest(query="plants")
        )
    assert exc.value.status == 503 and waits == [0, 1, 0]
    a, b, c, d, e, f, g = transport.requests
    assert a == b and c == d and e == f
    assert c.method == e.method == "POST" and c.body == e.body
    assert e.url.endswith("/result") and g.url.endswith("/next") and g.method == "GET"


async def test_directory_total_wait(waits: list[float]) -> None:
    transport = QueueTransport(
        busy(429, "20"),
        response('{"items":[],"next":"/next"}', content_type="application/json"),
        busy(503, "11"),
    )
    with pytest.raises(DirectoryRequestError) as exc:
        await DirectoryClient(transport=transport).collect_services(SearchRequest())
    assert exc.value.status == 503 and waits == [20] and len(transport.requests) == 3


@pytest.mark.parametrize(
    "policy",
    [
        ReadRetryPolicy(max_retries=0),
        ReadRetryPolicy(max_wait_seconds=1),
        ReadRetryPolicy(timeout_seconds=1),
    ],
)
async def test_controls(policy: ReadRetryPolicy, waits: list[float]) -> None:
    transport = QueueTransport(busy(429, "2"))
    with pytest.raises(ServiceRequestError):
        await ServiceClient(ORIGIN, transport=transport, retry_policy=policy).inspect()
    assert len(transport.requests) == 1 and not waits


async def test_invalid_controls() -> None:
    with pytest.raises(ValueError):
        ReadRetryPolicy(max_retries=4)
    with pytest.raises(ValueError):
        ReadRetryPolicy(max_wait_seconds=31)
    with pytest.raises(ValueError):
        ReadRetryPolicy(timeout_seconds=0)


async def test_dispatch_deadline() -> None:
    class Stalled(QueueTransport):
        async def send(self, request: HttpRequest) -> HttpResponse:
            self.requests.append(request)
            await asyncio.Event().wait()
            raise AssertionError

    transport = Stalled()
    with pytest.raises(TimeoutError):
        await ServiceClient(
            ORIGIN, transport=transport, retry_policy=ReadRetryPolicy(timeout_seconds=0.01)
        ).inspect()
    assert len(transport.requests) == 1


async def test_cancellation(monkeypatch: pytest.MonkeyPatch) -> None:
    started = asyncio.Event()

    async def pause(delay: float) -> None:
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(retry, "_sleep", pause)
    transport = QueueTransport(busy())
    task = asyncio.create_task(ServiceClient(ORIGIN, transport=transport).inspect())
    await asyncio.wait_for(started.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(transport.requests) == 1


async def test_action_does_not_retry(waits: list[float]) -> None:
    transport = QueueTransport(busy())
    with pytest.raises(ServiceRequestError):
        await ServiceClient(ORIGIN, transport=transport).resolve_action("item", "buy")
    assert len(transport.requests) == 1 and not waits


async def test_late_wakeup(monkeypatch: pytest.MonkeyPatch) -> None:
    ticks = iter([0, 1, 31])
    monkeypatch.setattr(retry, "monotonic", lambda: next(ticks))
    transport = QueueTransport(busy())
    with pytest.raises(ServiceRequestError):
        await ServiceClient(ORIGIN, transport=transport).inspect()
    assert len(transport.requests) == 1


async def test_duplicate_header(waits: list[float]) -> None:
    transport = QueueTransport(
        response("", status=503, headers={"retry-after": "1", "Retry-After": "1"})
    )
    with pytest.raises(ServiceRequestError):
        await ServiceClient(ORIGIN, transport=transport).inspect()
    assert len(transport.requests) == 1 and not waits


async def test_past_http_date() -> None:
    transport = QueueTransport(
        busy(429, "Sun, 06 Nov 1994 08:49:37 GMT"), response(SERVICE_DOCUMENT)
    )
    await ServiceClient(ORIGIN, transport=transport).inspect()
    assert len(transport.requests) == 2


async def test_nested_client_respects_deadline(waits: list[float]) -> None:
    from offering_protocol.agent import Agent, AgentError, FederatedSearchRequest

    transport = QueueTransport(busy(429, "2"))
    directory = DirectoryClient(
        transport=transport, retry_policy=ReadRetryPolicy(timeout_seconds=1)
    )
    with pytest.raises(AgentError) as exc:
        await Agent(directory=directory).search_offerings_across_services(FederatedSearchRequest())
    assert exc.value.status == 429 and len(transport.requests) == 1 and not waits
