import asyncio
import json

import pytest

from helpers import OFFERING, SERVICE_DOCUMENT, QueueTransport, response
from offering_protocol.agent import Agent, FederatedSearchRequest, ServiceClient
from offering_protocol.core import OfferingSearchRequest
from offering_protocol.directory import DirectoryClient, DirectoryService
from offering_protocol.directory.transport import HttpRequest, HttpResponse

pytestmark = pytest.mark.asyncio


class Factory:
    def __init__(self, clients: dict[str, QueueTransport]) -> None:
        self.clients = clients

    def create(self, service: DirectoryService) -> ServiceClient:
        return ServiceClient(service.service_origin, transport=self.clients[service.service_origin])


def provider(
    kind: str, *values: object, count: int = 27, empty: bool = False, more: bool = False
) -> QueueTransport:
    document = json.loads(SERVICE_DOCUMENT)
    document["operations"].append({"name": "search-offerings", "authentication": "not-required"})
    document["search_capabilities"] = {
        "filters": {
            "inline": [
                {
                    "description": "Size",
                    "id": "size",
                    "operators": ["eq"],
                    "title": "Size",
                    "type": kind,
                    "refinable": True,
                }
            ]
        }
    }
    page: dict[str, object] = {
        "items": [] if empty else [json.loads(OFFERING)],
        "odp_version": "1.0",
    }
    if values:
        page["refinements"] = [
            {
                "filter_id": "size",
                "values": [
                    {"value": v, "count": count + i, "count_relation": "lower_bound"}
                    for i, v in enumerate(values)
                ],
            }
        ]
    if more:
        page["next"] = "/odp/offerings?cursor=next"
    continuation = {
        "odp_version": "1.0",
        "items": [json.loads(OFFERING.replace("rubber-plant", name)) for name in ["fern", "rose"]],
    }
    return QueueTransport(
        response(json.dumps(document)),
        response(json.dumps(page)),
        response(json.dumps(continuation)),
    )


def agent_for(*providers: QueueTransport) -> Agent:
    clients = {f"https://shop{i}.example": t for i, t in enumerate(providers)}
    items = [
        {
            "description": "Plants",
            "indexed_at": "2026-08-25T00:00:00Z",
            "language": "en",
            "localizations": ["en"],
            "name": f"Shop {i}",
            "operations": json.loads(SERVICE_DOCUMENT)["operations"],
            "service_origin": origin,
        }
        for i, origin in enumerate(clients)
    ]
    directory = DirectoryClient(
        transport=QueueTransport(
            response(json.dumps({"items": items}), content_type="application/json")
        )
    )
    return Agent(directory=directory, factory=Factory(clients))


REQUEST = FederatedSearchRequest(
    offerings=OfferingSearchRequest(query="plant", refinements=["size"]),
    max_offerings_per_service=2,
    concurrency=2,
)


async def test_scoped_counts_and_compatibility() -> None:
    first = provider("integer", 5, more=True)
    second = provider("string", "small", empty=True, count=0)
    third = provider("boolean", 1)
    agent = agent_for(first, second, third)
    a, b, c = await agent.search_offering_results_across_services(REQUEST)
    assert [r.service.name for r in (a, b, c)] == ["Shop 0", "Shop 1", "Shop 2"]
    assert [item.id for item in a.offerings] == ["rubber-plant", "fern"]
    assert len(first.requests) == 3 and first.requests[-1].method == "GET"
    assert json.loads(first.requests[1].body)["refinements"] == ["size"]
    assert not b.offerings and not a.issues and not b.issues
    assert len(a.refinements) == len(b.refinements) == 1
    assert [
        (
            r.refinements[0].definition.filter_type,
            r.refinements[0].group.values[0].value,
            r.refinements[0].group.values[0].count,
        )
        for r in (a, b)
    ] == [("integer", 5, 27), ("string", "small", 0)]
    assert a.refinements[0].group.values[0].count_relation == "lower_bound"
    assert c.offerings and not c.refinements and c.issues[0].filter_id == "size"
    events = await agent_for(
        provider("integer", 5, more=True), provider("string", "s", empty=True)
    ).search_offerings_across_services(REQUEST)
    assert [e.offering.id for e in events if e.offering] == ["rubber-plant", "fern"]


@pytest.mark.parametrize(
    ("kind", "values", "valid"),
    [
        ("number", [2.5], True),
        ("boolean", [False], True),
        ("decimal", ["1.0", "1.00"], False),
        ("decimal", ["2e1"], False),
        ("date", ["2026-02-28"], True),
        ("date", ["2026-02-29"], False),
        ("date-time", ["2026-01-01T00:00:00Z", "2026-01-01T01:00:00+01:00"], False),
        ("date-time", ["yesterday"], False),
        ("string", [], True),
    ],
)
async def test_value_semantics(kind: str, values: list[object], valid: bool) -> None:
    (result,) = await agent_for(provider(kind, *values)).search_offering_results_across_services(
        REQUEST
    )
    assert result.offerings
    assert bool(result.issues) != valid
    assert bool(result.refinements) == (valid and bool(values))


async def test_unavailable_definition_and_collection() -> None:
    client = provider("integer", 4)
    document = json.loads(client.responses[0].body)
    del document["search_capabilities"]
    client.responses[0] = response(json.dumps(document))
    (result,) = await agent_for(client).search_offering_results_across_services(REQUEST)
    assert not result.offerings and result.issues
    assert [r.method for r in client.requests] == ["GET"]
    request = FederatedSearchRequest(
        offerings=OfferingSearchRequest(query="plant", refinements=["size"], collection_id="plants")
    )
    (result,) = await agent_for(provider("integer", 4)).search_offering_results_across_services(
        request
    )
    assert result.offerings and result.issues


async def test_factory_failure_is_scoped() -> None:
    class RefusingFactory:
        def create(self, service: DirectoryService) -> ServiceClient:
            raise ValueError("Service disabled by caller")

    agent = agent_for(provider("integer", 5))
    agent.factory = RefusingFactory()
    (result,) = await agent.search_offering_results_across_services(REQUEST)
    assert result.issues[0].message == "Service disabled by caller"


async def test_linked_definition_limit_preserves_items() -> None:
    client = provider("integer", 4)
    document = json.loads(client.responses[0].body)
    document["search_capabilities"] = {"filters": {"linked": {"href": "/filters"}}}
    client.responses[0] = response(json.dumps(document))
    client.responses.insert(1, response("x" * 524289))
    (result,) = await agent_for(client).search_offering_results_across_services(REQUEST)
    assert result.offerings and result.issues[0].code == "RESPONSE_LIMIT_EXCEEDED"
    assert [r.method for r in client.requests] == ["GET", "GET", "POST"]


@pytest.mark.parametrize("browse", [False, True])
@pytest.mark.parametrize("scenario", ["429", "invalid", "groups", "first", "cap", "third"])
async def test_partial_discovery(browse: bool, scenario: str) -> None:
    request = FederatedSearchRequest(
        offerings=OfferingSearchRequest() if browse else REQUEST.offerings,
        max_offerings_per_service=10 if scenario == "cap" else 12,
    )
    ids = [f"plant{i}" for i in range(10)]
    expected = [] if scenario == "first" else ids + (["extra"] if scenario == "third" else [])
    for grouped in (True, False):
        a = provider("integer", 5, more=True)
        page = json.loads(a.responses[1].body)
        if browse:
            del page["refinements"]
        page["items"] = [{"id": identifier, "name": "Plant"} for identifier in ids]
        failure = response("", status=429, headers={"retry-after": "60"})
        a.responses[1] = failure if scenario == "first" else response(json.dumps(page))
        a.responses[2] = failure
        if scenario == "invalid":
            a.responses[2] = response(
                '{"odp_version":"1.0","items":[{"id":"bad","name":"Bad"},{}]}'
            )
        if scenario == "groups":
            a.responses[2] = response(
                json.dumps(
                    {
                        "odp_version": "1.0",
                        "items": [{"id": "bad", "name": "Bad"}],
                        "refinements": [
                            {"filter_id": "size", "values": [{"value": 5, "count": 2}]}
                        ],
                    }
                )
            )
        if scenario == "third":
            a.responses[2] = response(
                '{"odp_version":"1.0","items":[{"id":"extra","name":"Extra"}],"next":"/third"}'
            )
            a.responses.append(failure)
        agent = agent_for(a, provider("string"))
        if grouped:
            first, second = await agent.search_offering_results_across_services(request)
            assert first.service.name == "Shop 0"
            assert [item.id for item in first.offerings] == expected
            if browse or scenario == "first":
                assert not first.refinements
            else:
                assert first.refinements[0].group.values[0].count == 27
            assert [item.id for item in second.offerings] == ["rubber-plant"] and not second.issues
            statuses = [issue.status for issue in first.issues]
        else:
            events = await agent.search_offerings_across_services(request)
            assert events[-1].service.name == "Shop 1" and events[-1].offering
            assert events[-1].offering.id == "rubber-plant"
            assert all(e.service.name == "Shop 0" for e in events[:-1])
            assert [e.offering.id for e in events[:-1] if e.offering] == expected
            statuses = [e.status for e in events if e.issue is not None]
            if statuses:
                assert events[-2].issue is not None
        assert statuses == (
            [] if scenario == "cap" else [None if scenario in {"invalid", "groups"} else 429]
        )
        assert [r.method for r in a.requests] == ["GET", "GET" if browse else "POST"] + ["GET"] * (
            0 if scenario in {"first", "cap"} else 2 if scenario == "third" else 1
        )


async def test_cancel_continuation() -> None:
    started = asyncio.Event()

    class Waiting(QueueTransport):
        async def send(self, request: HttpRequest) -> HttpResponse:
            if len(self.requests) == 2:
                self.requests.append(request)
                started.set()
                await asyncio.Event().wait()
            return await super().send(request)

    a = Waiting(*provider("integer", 5, more=True).responses)
    task = asyncio.create_task(agent_for(a).search_offering_results_across_services(REQUEST))
    await asyncio.wait_for(started.wait(), timeout=3)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(a.requests) == 3


@pytest.mark.parametrize("grouped", [True, False])
async def test_collection_browse(grouped: bool) -> None:
    transport = provider("integer", more=True)
    doc = json.loads(transport.responses[0].body)
    doc["operations"].pop()
    for name in ("get-collection", "list-collections", "list-collection-offerings"):
        doc["operations"].append({"name": name, "authentication": "not-required"})
    del doc["search_capabilities"]
    transport.responses[0] = response(json.dumps(doc))
    request = FederatedSearchRequest(
        offerings=OfferingSearchRequest(collection_id="plants", limit=1)
    )
    agent = agent_for(transport)
    if grouped:
        (group,) = await agent.search_offering_results_across_services(request)
        assert not group.issues and len(group.offerings) == 3
    else:
        events = await agent.search_offerings_across_services(request)
        assert len(events) == 3 and all(e.offering for e in events)
    _, initial, continuation = transport.requests
    assert initial.method == "GET" and "/collections/plants/offerings?" in initial.url
    assert "limit=1" in initial.url and "cursor=next" in continuation.url


async def test_concurrent_retry_budget() -> None:
    busy = response("", status=503, headers={"retry-after": "0"})
    a, b = provider("integer", 3, more=True), provider("integer", 2)
    a.responses.pop()
    a.responses.extend([busy] * 4)
    b.responses.appendleft(busy)
    agent = agent_for(a, b)
    left, right = await agent.search_offering_results_across_services(REQUEST)
    assert left.offerings and left.refinements[0].group.values[0].count == 27
    assert left.issues[0].status == 503 and right.offerings and not right.issues
    assert len(a.requests) == 5 and len(b.requests) == 3
    assert a.requests[2:] == [a.requests[2]] * 3


@pytest.mark.parametrize("grouped", [True, False])
async def test_selector_checked_per_service(grouped: bool) -> None:
    a, b = provider("string", "large"), provider("integer", 5)
    agent = agent_for(a, b)
    selector = OfferingSearchRequest.model_validate(
        {
            "query": "fern",
            "filters": [{"id": "size", "operator": "eq", "value": 5}],
            "refinements": ["size"],
        }
    )
    request = FederatedSearchRequest(offerings=selector)
    if grouped:
        failed, valid = await agent.search_offering_results_across_services(request)
        assert failed.issues and not failed.offerings
        assert (
            valid.offerings
            and not valid.issues
            and valid.refinements[0].group.values[0].count == 27
        )
    else:
        issue, item = await agent.search_offerings_across_services(request)
        assert issue.issue and item.offering
    assert [r.method for r in a.requests] == ["GET"]
    assert [r.method for r in b.requests] == ["GET", "POST"]
    assert json.loads(b.requests[1].body) == {"odp_version": "1.0", **selector.to_dict()}


@pytest.mark.parametrize("collection", [True, False])
async def test_text_search_keeps_existing_unrequested_group_issue(collection: bool) -> None:
    selector = (
        OfferingSearchRequest(query="fern", collection_id="plants")
        if collection
        else OfferingSearchRequest(query="fern")
    )
    client = provider("integer", 3)
    (result,) = await agent_for(client).search_offering_results_across_services(
        FederatedSearchRequest(offerings=selector)
    )
    assert result.offerings and result.issues and not result.refinements
    assert [r.method for r in client.requests] == ["GET", "POST"]


@pytest.mark.parametrize("grouped", [False, True])
async def test_mixed_refinements_share_catalog(grouped: bool) -> None:
    transport = provider("boolean", "true", more=True)
    doc = json.loads(transport.responses[0].body)
    definitions = doc["search_capabilities"]["filters"]["inline"]
    definitions.extend(
        [{**definitions[0], "id": name, "type": "string"} for name in ("text", "missing")]
    )
    transport.responses[0] = response(json.dumps(doc))
    body = json.loads(transport.responses[1].body)
    body["refinements"].append({**body["refinements"][0], "filter_id": "text"})
    transport.responses[1] = response(json.dumps(body))
    transport.responses[2] = response("", status=410)
    request = OfferingSearchRequest(query="plants", refinements=["size", "text", "missing"])
    if grouped:
        (result,) = await agent_for(transport).search_offering_results_across_services(
            FederatedSearchRequest(offerings=request)
        )
        assert [x.id for x in result.offerings] == ["rubber-plant"]
        assert [(i.filter_id, i.status) for i in result.issues] == [(None, 410), ("size", None)]
        (resolved,) = result.refinements
        assert resolved.definition.id == "text"
        group = resolved.group
    else:
        async with ServiceClient("https://shop0.example", transport=transport) as client:
            page = await client.search_offerings(request)
        assert [x.id for x in page.items] == ["rubber-plant"] and page.next
        (group,) = page.refinements
    assert group.filter_id == "text"
    (bucket,) = group.values
    assert (bucket.value, bucket.count, bucket.count_relation) == ("true", 27, "lower_bound")
    assert [r.method for r in transport.requests] == ["GET", "POST"] + (["GET"] if grouped else [])


@pytest.mark.parametrize("scoped", [False, True])
async def test_unresolved_or_unrequested_group_never_fetches_again(scoped: bool) -> None:
    for grouped in (False, True):
        transport = provider("boolean", True)
        doc = json.loads(transport.responses[0].body)
        del doc["search_capabilities"]
        transport.responses[0] = response(json.dumps(doc))
        request = (
            OfferingSearchRequest(query="plant", collection_id="plants", refinements=["size"])
            if scoped
            else OfferingSearchRequest(query="plant")
        )
        if grouped:
            (result,) = await agent_for(transport).search_offering_results_across_services(
                FederatedSearchRequest(offerings=request)
            )
            assert result.offerings and not result.refinements
            assert result.issues[-1].filter_id == "size" and result.issues[-1].code is None
        else:
            async with ServiceClient("https://shop0.example", transport=transport) as client:
                page = await client.search_offerings(request)
            assert page.items and not page.refinements
        assert [r.method for r in transport.requests] == ["GET", "POST"]
