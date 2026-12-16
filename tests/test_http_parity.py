"""Loopback HTTP fixtures with the SDK's HTTPX stream and header handling."""

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import timedelta
from urllib.parse import urlsplit

import pytest
import pytest_asyncio

from helpers import OFFERING, OFFERING_PAGE, SERVICE_DOCUMENT, QueueTransport, response
from offering_protocol.agent import (
    Agent,
    AgentError,
    CacheResource,
    FederatedSearchRequest,
    MemoryCache,
    ServiceClient,
    ServiceRequestError,
)
from offering_protocol.agent.cache import utc_now
from offering_protocol.core import OfferingSearchRequest
from offering_protocol.directory import (
    DirectoryClient,
    DirectoryError,
    DirectoryRequestError,
    SearchRequest,
    TransportError,
)
from offering_protocol.directory.transport import HttpRequest, HttpResponse, HttpxTransport

pytestmark = pytest.mark.asyncio
ORIGIN = "https://one.example"
SEARCH = SERVICE_DOCUMENT.replace(
    '"name":"list-offerings"}',
    '"name":"list-offerings"},{"authentication":"not-required","name":"search-offerings"}',
)
LIMIT = "RESPONSE_LIMIT_EXCEEDED"


class Wire(HttpxTransport):
    def __init__(self) -> None:
        super().__init__(allow_local_network=True)
        self.requests: list[str] = []
        self.replies: list[bytes] = []
        self.origin = ""

    async def send(self, request: HttpRequest) -> HttpResponse:
        target = urlsplit(request.url)
        return await super().send(
            replace(request, url=self.origin + target.path + "?" + target.query)
        )

    def reply(
        self,
        body: str = "",
        status: int = 200,
        headers: str = "",
        media: str = "application/odp+json",
    ) -> None:
        self.replies.append(
            f"HTTP/1.1 {status} Test\r\nConnection: close\r\n"
            f"Content-Type: {media}\r\n{headers}\r\n{body}".encode()
        )

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        head = (await reader.readuntil(b"\r\n\r\n")).decode().lower()
        size = int(head.partition("content-length: ")[2].partition("\r\n")[0] or "0")
        self.requests.append(head + (await reader.readexactly(size)).decode())
        if self.replies:
            writer.write(self.replies.pop(0))
        writer.close()


@pytest_asyncio.fixture
async def wire(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Wire]:
    adapter = Wire()
    async with await asyncio.start_server(adapter.handle, "127.0.0.1", 0) as server:
        adapter.origin = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        monkeypatch.setattr("offering_protocol.agent.client.HttpxTransport", lambda **kw: adapter)
        try:
            yield adapter
        finally:
            await adapter.aclose()


@pytest.mark.parametrize("supporting", [False, True])
@pytest.mark.parametrize(
    "policy",
    [
        "",
        "no-store",
        "private",
        "max-age=0",
        "max-age=100\r\nCache-Control: no-store",
        "private\r\nCache-Control: max-age=100",
    ],
)
async def test_route(wire: Wire, supporting: bool, policy: str) -> None:
    client = ServiceClient(ORIGIN, cache=MemoryCache())
    for name in ["a", "b"]:
        wire.reply(status=302, headers=f"Location: /{name}\r\nCache-Control: {policy}\r\n")
        wire.reply(
            '{"id":"' + name + '"}'
            if supporting
            else SERVICE_DOCUMENT.replace("Indica Flowers", name),
            headers='Cache-Control: max-age=600\r\nETag: "tag"\r\n',
            media="application/json" if supporting else "application/odp+json",
        )
        if supporting:
            result = await client._supporting_json(
                ORIGIN + "/schema",
                CacheResource.ATTRIBUTE_SCHEMA,
                "application/json",
                {"application/json"},
                1024,
            )
            assert result["id"] == name
        else:
            assert (await client.inspect()).document.name == name
    assert len(wire.requests) == 4
    assert all("if-none-match" not in r for r in wire.requests)


@pytest.mark.parametrize("status", [301, 302, 303])
async def test_redirected_get_revalidation(wire: Wire, status: int) -> None:
    client = ServiceClient(ORIGIN)
    wire.reply(SEARCH)
    wire.reply(status=status, headers="Location: /result\r\nCache-Control: max-age=60\r\n")
    wire.reply(OFFERING_PAGE, headers='Cache-Control: max-age=0\r\nETag: "v"\r\n')
    wire.reply(status=304)
    for _ in range(2):
        await client.search_offerings(OfferingSearchRequest(query="plant"))
    assert len(wire.requests) == 4
    for r in wire.requests[2:]:
        assert r.startswith("get /result ") and "plant" not in r
    assert 'if-none-match: "v"' in wire.requests[3]


@pytest.mark.parametrize("redirect", [None, 307, 308])
@pytest.mark.parametrize("unexpected_304", [False, True])
async def test_stale_post(wire: Wire, redirect: int | None, unexpected_304: bool) -> None:
    client = ServiceClient(ORIGIN)
    wire.reply(SEARCH)
    if redirect:
        wire.reply(status=redirect, headers="Location: /result\r\nCache-Control: max-age=60\r\n")
    wire.reply(
        OFFERING_PAGE,
        headers='Cache-Control: max-age=0\r\nETag: "v"\r\n'
        "Last-Modified: Tue, 01 Dec 2026 12:00:00 GMT\r\n",
    )
    request = OfferingSearchRequest(query="plant")
    assert (await client.search_offerings(request)).items
    if unexpected_304:
        wire.reply(status=304)
        with pytest.raises(AgentError):
            await client.search_offerings(request)
    else:
        wire.reply('{"items":[],"odp_version":"1.0"}', headers="Cache-Control: max-age=60\r\n")
        for _ in range(2):
            assert not (await client.search_offerings(request)).items
    assert len(wire.requests) == (4 if redirect else 3)
    first, second = wire.requests[-2:]
    assert second.startswith("post ") and second.splitlines()[0] == first.splitlines()[0]
    assert second.partition("\r\n\r\n")[2] == first.partition("\r\n\r\n")[2]
    assert "plant" in second
    assert "if-none-match" not in second and "if-modified-since" not in second


DIRECTORY = json.dumps(
    {
        "items": [
            {
                "description": "Plants",
                "indexed_at": "2026-08-25T00:00:00Z",
                "language": "en",
                "localizations": ["en"],
                "name": "One",
                "operations": json.loads(SERVICE_DOCUMENT)["operations"],
                "service_origin": ORIGIN,
            }
        ]
    }
)
ACTION = json.dumps(
    {
        **json.loads(OFFERING),
        "actions": [
            {
                "authentication": "not-required",
                "id": "purchase",
                "openapi": {"operation_id": "purchasePlant", "url": ORIGIN + "/schema.json"},
                "rel": "purchase",
            }
        ],
    }
)
OPENAPI = json.dumps(
    {
        "openapi": "3.1.0",
        "servers": [{"url": "./orders"}, {"url": "https://api.example/"}],
        "paths": {"/purchase": {"post": {"operationId": "purchasePlant", "responses": {}}}},
    }
)


@pytest.mark.parametrize(
    "path", ["directory", "agent", "inspect", "catalog", "group", "events", "action", "schema"]
)
@pytest.mark.parametrize(
    "case", ["declared", "streamed", "broken", "malformed", "401", "402", "429"]
)
async def test_public_errors(wire: Wire, path: str, case: str) -> None:
    if path in {"events", "group"}:
        wire.reply(DIRECTORY, media="application/json")
    if path in {"events", "group", "catalog", "action", "schema"}:
        wire.reply(SERVICE_DOCUMENT)
    if path == "action":
        wire.reply(ACTION)
    if path == "schema":
        wire.reply(
            json.dumps(
                {
                    **json.loads(OFFERING),
                    "schema": {"url": ORIGIN + "/schema"},
                    "attributes": {"name": "a"},
                }
            )
        )
    expected = len(wire.replies) + 1
    status = int(case) if case.isdigit() else None
    if case == "streamed" or case == "402":
        wire.reply("x" * 1_048_577, status or 200)
    elif case == "malformed":
        wire.reply(
            "{",
            media="application/json"
            if path in {"directory", "agent", "action"}
            else "application/odp+json",
        )
    else:
        length = 10 if case in {"broken", "429"} else 9_389_147
        wire.reply("x", status or 200, f"Content-Length: {length}\r\n")
    directory = DirectoryClient(transport=wire)
    agent = Agent(directory=directory)
    client = ServiceClient(ORIGIN)
    code = LIMIT if case in {"declared", "streamed"} else None
    if path == "group":
        (group,) = await agent.search_offering_results_across_services(FederatedSearchRequest())
        assert not group.offerings
        (issue,) = group.issues
        assert (issue.code, issue.status) == (code, status)
    elif path == "events":
        (event,) = await agent.search_offerings_across_services(FederatedSearchRequest())
        assert event.issue and (event.code, event.status) == (code, status)
    elif path == "schema":
        details = await client.get_offering_details("rubber-plant")
        assert (details.issues[0].code, details.issues[0].status) == (code, status)
    elif path == "directory":
        with pytest.raises((DirectoryError, TransportError)) as caught:
            await directory.search_services(SearchRequest())
        assert isinstance(caught.value, (DirectoryError, TransportError))
        assert caught.value.code == code
        if status:
            assert isinstance(caught.value, DirectoryRequestError) and caught.value.status == status
    else:
        with pytest.raises(AgentError) as failed:
            if path == "agent":
                await agent.search_offering_results_across_services(FederatedSearchRequest())
            elif path == "inspect":
                await client.inspect()
            elif path == "catalog":
                await client.list_offerings()
            else:
                await client.resolve_action("rubber-plant", "purchase")
        assert (failed.value.code, failed.value.status) == (code, status)
        if status and path != "agent":
            assert isinstance(failed.value, ServiceRequestError)
    assert len(wire.requests) == expected


async def test_openapi(wire: Wire) -> None:
    wire.reply(SERVICE_DOCUMENT)
    wire.reply(ACTION)
    wire.reply(status=302, headers="Location: /spec/openapi.json\r\n")
    wire.reply(
        OPENAPI.ljust(1_048_576), headers="Content-Length: 1048576\r\n", media="application/json"
    )
    client = ServiceClient(ORIGIN)
    action = await client.resolve_action("rubber-plant", "purchase")
    assert action.openapi_document == json.loads(OPENAPI)
    assert action.action.openapi and action.action.openapi.url == ORIGIN + "/schema.json"
    assert wire.requests[-1].startswith("get /spec/openapi.json ")
    assert len(wire.requests) == 4
    wire.reply(OPENAPI.ljust(1_048_577), media="application/json")
    with pytest.raises(AgentError) as failure:
        await client.resolve_action("rubber-plant", "purchase")
    assert failure.value.code == LIMIT


async def test_buffered_directory() -> None:
    directory = DirectoryClient(transport=QueueTransport(response("x" * 524289)))
    with pytest.raises(DirectoryError) as caught:
        await directory.search_services(SearchRequest())
    assert caught.value.code == LIMIT


@pytest.mark.parametrize("size", [2_097_153, 4_194_304, 4_194_305, 9_389_147])
async def test_explicit_budget(wire: Wire, size: int) -> None:
    request = HttpRequest("GET", ORIGIN + "/large", maximum_response_bytes=4_194_304)
    wire.reply("x" * size)
    if size <= request.maximum_response_bytes:
        assert len((await wire.send(request)).body) == size
    else:
        with pytest.raises(TransportError) as caught:
            await wire.send(request)
        assert caught.value.code == LIMIT


@pytest.mark.parametrize("supporting", [False, True])
async def test_shortest_route_and_validators(
    wire: Wire, monkeypatch: pytest.MonkeyPatch, supporting: bool
) -> None:
    now = utc_now()
    monkeypatch.setattr("offering_protocol.agent.client.utc_now", lambda: now)
    client = ServiceClient(ORIGIN)

    async def read() -> None:
        if supporting:
            await client._supporting_json(
                ORIGIN + "/schema",
                CacheResource.ATTRIBUTE_SCHEMA,
                "application/json",
                {"application/json"},
                1024,
            )
        else:
            await client.inspect()

    wire.reply(status=302, headers="Location: /mid\r\nCache-Control: max-age=20\r\n")
    wire.reply(status=302, headers="Location: /a\r\nCache-Control: max-age=2\r\n")
    wire.reply(
        "{}" if supporting else SERVICE_DOCUMENT,
        headers='ETag: "a"\r\nCache-Control: max-age=100\r\n',
        media="application/json" if supporting else "application/odp+json",
    )
    await read()
    await read()
    assert len(wire.requests) == 3
    now += timedelta(seconds=2)
    wire.reply(status=302, headers="Location: /a\r\n")
    wire.reply(status=304)
    await read()
    assert "if-none-match" not in wire.requests[3]
    assert 'if-none-match: "a"' in wire.requests[4]
    wire.reply(status=302, headers="Location: /b\r\n")
    wire.reply(status=304)
    with pytest.raises(AgentError, match="without a cached"):
        await read()
    assert all("if-none-match" not in r for r in wire.requests[5:])


@pytest.mark.parametrize("path", ["inspect", "catalog", "supporting"])
@pytest.mark.parametrize("directive", ["private", "no-store"])
@pytest.mark.parametrize("first", [False, True])
@pytest.mark.parametrize("revalidate", [False, True])
async def test_repeated_directives(
    wire: Wire, path: str, directive: str, first: bool, revalidate: bool
) -> None:
    client = ServiceClient(ORIGIN)
    if path == "catalog":
        wire.reply(SERVICE_DOCUMENT)
    media = "application/json" if path == "supporting" else "application/odp+json"
    body = {"supporting": "{}", "inspect": SERVICE_DOCUMENT, "catalog": OFFERING_PAGE}[path]
    policies = [directive, "max-age=600"]
    if first:
        policies.reverse()
    if revalidate:
        wire.reply(body, headers='ETag: "old"\r\nCache-Control: max-age=0\r\n', media=media)
    wire.reply(
        "" if revalidate else body,
        304 if revalidate else 200,
        "".join(f"Cache-Control: {p}\r\n" for p in policies),
        media,
    )
    wire.reply(body, media=media)
    for _ in range(3 if revalidate else 2):
        if path == "inspect":
            await client.inspect()
        elif path == "catalog":
            await client.list_offerings()
        else:
            await client._supporting_json(
                ORIGIN + "/schema",
                CacheResource.ATTRIBUTE_SCHEMA,
                "application/json",
                {"application/json"},
                1024,
            )
    assert not wire.replies
    if revalidate:
        assert 'if-none-match: "old"' in wire.requests[-2]
    assert "if-none-match" not in wire.requests[-1]


@pytest.mark.parametrize("shared", [True, False])
async def test_post_shared_age(wire: Wire, shared: bool) -> None:
    wire.reply(SEARCH)
    wire.reply(OFFERING_PAGE, headers="Cache-Control: s-maxage=60\r\n")
    if not shared:
        wire.reply(OFFERING_PAGE)
    client = ServiceClient(ORIGIN, cache_partition=None if shared else "account")
    for _ in range(2):
        await client.search_offerings(OfferingSearchRequest(query="plant"))
    assert len(wire.requests) == (2 if shared else 3)


@pytest.mark.parametrize("mode", ["declared", "streamed", "interrupted"])
async def test_unreadable_retryable_error(wire: Wire, mode: str) -> None:
    headers = "Retry-After: 0\r\n"
    if mode != "streamed":
        headers += "Content-Length: 20000\r\n" if mode == "declared" else "Content-Length: 12\r\n"
    wire.reply("x" * 20000 if mode == "streamed" else "x", 503, headers)
    with pytest.raises(ServiceRequestError) as exc:
        await ServiceClient(ORIGIN).inspect()
    assert exc.value.status == 503 and len(wire.requests) == 1


async def test_directory_and_services_share_retries(wire: Wire) -> None:
    wire.reply("", 429, "Retry-After: 0\r\n")
    wire.reply(DIRECTORY, media="application/json")
    wire.reply("", 503, "Retry-After: 0\r\n")
    wire.reply(SERVICE_DOCUMENT)
    wire.reply("", 429, "Retry-After: 0\r\n")
    wire.reply("", 503, "Retry-After: 0\r\n")
    agent = Agent(directory=DirectoryClient(transport=wire))
    (result,) = await agent.search_offering_results_across_services(FederatedSearchRequest())
    assert result.issues[0].status == 503
    assert len(wire.requests) == 6 and not wire.replies
