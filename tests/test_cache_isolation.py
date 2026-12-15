from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

from helpers import OFFERING_PAGE, SERVICE_DOCUMENT, QueueTransport, response
from offering_protocol.agent import (
    AgentError,
    CacheFallbacks,
    CacheRecord,
    CacheRequest,
    CacheResource,
    Freshness,
    MemoryCache,
    ServiceClient,
)
from offering_protocol.directory import HttpRequest, HttpResponse

_ORIGIN = "https://demo.inflowpay.ai"
_SCHEMA = "https://schemas.example/catalog.json"
_NEXT_PAGE = '{"items":[],"odp_version":"1.0"}'


class RecordingCache:
    def __init__(self) -> None:
        self.records: dict[str, CacheRecord] = {}
        self.reads: list[CacheRequest] = []
        self.writes: list[CacheRequest] = []
        self.deletes: list[CacheRequest] = []

    async def get(self, request: CacheRequest) -> CacheRecord | None:
        await asyncio.sleep(0)
        self.reads.append(request)
        return self.records.get(request.key)

    async def set(self, request: CacheRequest, record: CacheRecord) -> None:
        await asyncio.sleep(0)
        self.writes.append(request)
        self.records[request.key] = record

    async def delete(self, request: CacheRequest) -> None:
        await asyncio.sleep(0)
        self.deletes.append(request)
        self.records.pop(request.key, None)


async def _read_schema(client: ServiceClient) -> dict[str, object]:
    return await client._supporting_json(
        _SCHEMA, CacheResource.ATTRIBUTE_SCHEMA, "application/json", {"application/json"}, 1024
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("supporting", [False, True])
@pytest.mark.parametrize("revalidate", [False, True])
@pytest.mark.parametrize(
    "directive",
    ["private, max-age=600", "max-age=600, s-maxage=0", "max-age=600, s-maxage=invalid"],
)
async def test_anonymous_async_cache_honors_shared_directives(
    monkeypatch: pytest.MonkeyPatch, supporting: bool, revalidate: bool, directive: str
) -> None:
    body, media_type = (
        ('{"type":"object"}', "application/json")
        if supporting
        else (SERVICE_DOCUMENT, "application/odp+json")
    )

    initial = response(
        body,
        content_type=media_type,
        headers={"cache-control": "max-age=0" if revalidate else directive, "etag": '"v1"'},
    )
    next_response = (
        response("", status=304, headers={"cache-control": directive})
        if revalidate
        else response(
            body, content_type=media_type, headers={"cache-control": directive, "etag": '"v1"'}
        )
    )
    transport = QueueTransport(initial, next_response, initial)
    monkeypatch.setattr(
        "offering_protocol.agent.client.HttpxTransport",
        lambda **_options: transport,
    )
    cache = RecordingCache()
    for _ in range(3):
        async with ServiceClient(_ORIGIN, async_cache=cache) as client:
            if supporting:
                assert await _read_schema(client) == {"type": "object"}
            else:
                assert (await client.inspect()).freshness is not Freshness.FRESH
    assert len(transport.requests) == len(cache.reads) == 3
    assert all(request.scope.partition is None for request in cache.reads)
    if directive.startswith("private"):
        assert len(cache.deletes) == (1 if revalidate else 3)
        assert len(cache.writes) == (2 if revalidate else 0)
        assert "if-none-match" not in transport.requests[2].headers
    else:
        assert len(cache.writes) == 3
        assert transport.requests[2].headers["if-none-match"] == '"v1"'


@pytest.mark.asyncio
@pytest.mark.parametrize("supporting", [False, True])
@pytest.mark.parametrize("vary_or_etag", ["vary", "etag"])
async def test_revalidation_does_not_keep_an_unusable_entry(
    monkeypatch: pytest.MonkeyPatch, supporting: bool, vary_or_etag: str
) -> None:
    if supporting:
        old_body, new_body = '{"title":"Old schema"}', '{"title":"New schema"}'
        media_type = "application/json"
    else:
        old_body = SERVICE_DOCUMENT
        new_body = SERVICE_DOCUMENT.replace("Indica Flowers", "New catalog")
        media_type = "application/odp+json"
    changed_headers = {"vary": "*"} if vary_or_etag == "vary" else {"etag": '"v2"'}
    transport = QueueTransport(
        response(
            old_body,
            content_type=media_type,
            headers={"cache-control": "max-age=0", "etag": '"v1"'},
        ),
        response("", status=304, headers={"cache-control": "max-age=600", **changed_headers}),
        response(new_body, content_type=media_type),
    )
    monkeypatch.setattr(
        "offering_protocol.agent.client.HttpxTransport", lambda **_options: transport
    )
    cache = RecordingCache()

    async def read() -> str:
        async with ServiceClient(_ORIGIN, async_cache=cache) as client:
            if supporting:
                return str((await _read_schema(client))["title"])
            return (await client.inspect()).document.name

    assert await read() == ("Old schema" if supporting else "Indica Flowers")
    if vary_or_etag == "etag":
        with pytest.raises(AgentError, match="ETag the cache does not hold"):
            await read()
    else:
        assert await read() == ("Old schema" if supporting else "Indica Flowers")
    assert cache.deletes == cache.writes
    assert not cache.records
    assert await read() == ("New schema" if supporting else "New catalog")
    assert len(transport.requests) == 3
    assert transport.requests[1].headers["if-none-match"] == '"v1"'
    assert "if-none-match" not in transport.requests[2].headers


@pytest.mark.asyncio
async def test_custom_supporting_clients_use_distinct_partitions() -> None:
    cache = RecordingCache()
    for expected in ("First", "Second"):
        transport = QueueTransport(
            response(f'{{"title":"{expected}"}}', content_type="application/json")
        )
        async with ServiceClient(
            _ORIGIN, async_cache=cache, supporting_transport=transport
        ) as client:
            assert await _read_schema(client) == {"title": expected}
            assert await _read_schema(client) == {"title": expected}
        assert len(transport.requests) == 1
    first, second = cache.writes
    assert first.resource is second.resource is CacheResource.ATTRIBUTE_SCHEMA
    assert first.scope.partition and second.scope.partition
    assert first.scope != second.scope
    assert first.key != second.key


@pytest.mark.asyncio
async def test_continuations_at_the_same_url_have_distinct_resources() -> None:
    cache = RecordingCache()
    page = response(_NEXT_PAGE, headers={"cache-control": "max-age=600"})
    transport = QueueTransport(page, page)
    async with ServiceClient(_ORIGIN, async_cache=cache, transport=transport) as client:
        assert not (await client.continue_collections("/odp/next")).items
        assert not (await client.continue_offerings("/odp/next")).items
    collection, offering = cache.writes
    assert collection.resource is CacheResource.COLLECTION_CONTINUATION
    assert offering.resource is CacheResource.OFFERING_CONTINUATION
    assert collection.scope == offering.scope
    assert collection.key != offering.key


@pytest.mark.asyncio
async def test_service_document_cache_respects_fallback_and_destination_policy() -> None:
    cache = MemoryCache()
    transport = QueueTransport(*(response(SERVICE_DOCUMENT) for _ in range(3)))
    for local, fallback, freshness in (
        (True, timedelta(minutes=10), Freshness.FETCHED),
        (False, timedelta(minutes=10), Freshness.FETCHED),
        (True, timedelta(), Freshness.FETCHED),
        (True, timedelta(minutes=10), Freshness.FRESH),
    ):
        async with ServiceClient(
            _ORIGIN,
            allow_local_network=local,
            cache=cache,
            cache_fallbacks=CacheFallbacks(service_document=fallback),
            cache_partition="fixture-account",
            transport=transport,
        ) as client:
            assert (await client.inspect()).freshness is freshness


def test_sync_and_async_adapters_cannot_both_be_selected() -> None:
    with pytest.raises(ValueError, match="cache or async_cache"):
        ServiceClient(_ORIGIN, cache=MemoryCache(), async_cache=RecordingCache())


@pytest.mark.asyncio
@pytest.mark.parametrize("resource", ["inspect", "catalog", "supporting"])
async def test_concurrent_custom_reads_remain_partitioned(resource: str) -> None:
    cache = RecordingCache()
    barrier = asyncio.Barrier(2)

    class ConcurrentTransport(QueueTransport):
        async def send(self, request: HttpRequest) -> HttpResponse:
            await barrier.wait()
            return await super().send(request)

    async def read(name: str) -> str:
        document = response(SERVICE_DOCUMENT.replace("Indica Flowers", name))
        page = response(OFFERING_PAGE.replace("Rubber Plant", name))
        schema = response(f'{{"name":"{name}"}}', content_type="application/json")
        transport = ConcurrentTransport(document, page)
        client = ServiceClient(
            _ORIGIN,
            async_cache=cache,
            transport=transport,
            supporting_transport=ConcurrentTransport(schema),
        )
        if resource == "inspect":
            return (await client.inspect()).document.name
        if resource == "catalog":
            return (await client.list_offerings()).items[0].name
        return str((await _read_schema(client))["name"])

    async with asyncio.timeout(5):
        assert list(await asyncio.gather(read("Alpha"), read("Beta"))) == ["Alpha", "Beta"]
    assert len({key.key for key in cache.writes}) == len(cache.writes)
