import json

import pytest

from helpers import OFFERING_PAGE, SERVICE_DOCUMENT, QueueTransport, response
from offering_protocol.agent import AgentError, ReadRetryPolicy, ServiceClient
from offering_protocol.core import OfferingSearchRequest

pytestmark = pytest.mark.asyncio
ORIGIN = "https://store.example"
SIZE = {
    "description": "Size",
    "id": "size",
    "operators": ["eq", "in", "exists"],
    "title": "Size",
    "type": "integer",
    "refinable": True,
}
SORT = {
    "description": "Size",
    "id": "smallest",
    "title": "Size",
    "keys": [{"direction": "ascending", "filter_id": "size", "missing": "last"}],
}


def document(linked: str = "", collection: bool = False) -> str:
    doc = json.loads(SERVICE_DOCUMENT)
    for name in ["search-offerings"] + (
        ["get-collection", "list-collections"] if collection else []
    ):
        doc["operations"].append({"name": name, "authentication": "not-required"})
    doc["search_capabilities"] = {
        "filters": {
            "inline": [
                SIZE,
                {
                    "description": "Type",
                    "id": "kind",
                    "title": "Kind",
                    "type": "string",
                    "operators": ["eq"],
                },
            ]
        },
        "sorts": {"inline": [SORT]},
    }
    if linked:
        doc["search_capabilities"][linked] = {"linked": {"href": "/" + linked}}
    return json.dumps(doc)


def request(**kw: object) -> OfferingSearchRequest:
    return OfferingSearchRequest.model_validate({"query": "fern", **kw})


def expression(value: object, op: str = "eq", key: str = "size") -> dict[str, object]:
    return {"id": key, "operator": op, "value": value}


@pytest.mark.parametrize(
    "selector",
    [
        request(filters=[expression(True)]),
        request(filters=[expression("4")]),
        request(filters=[expression(4, "gt")]),
        request(filters=[expression([1, True], "in")]),
        request(filters=[expression(1, "in")]),
        request(filters=[expression(1, "exists")]),
        request(filters=[expression([1])]),
        request(filters=[expression(1, key="missing")]),
        request(sort="missing"),
        request(refinements=["kind"]),
        request(refinements=["missing"]),
        request(collection_id="plants", filters=[expression("4")]),
    ],
)
async def test_reject_before_post(selector: OfferingSearchRequest) -> None:
    transport = QueueTransport(response(document()), response(OFFERING_PAGE))
    with pytest.raises(AgentError):
        await ServiceClient(ORIGIN, transport=transport).search_offerings(selector)
    assert [r.method for r in transport.requests] == ["GET"]


@pytest.mark.parametrize(
    "selector",
    [
        request(
            filters=[expression(4), expression([1, 3], "in"), expression(True, "exists")],
            sort="smallest",
            refinements=["size"],
        ),
        request(
            collection_id="plants",
            include_descendants=True,
            filters=[expression(2, key="local")],
            sort="custom",
            refinements=["local"],
        ),
    ],
)
async def test_scope_preserved(selector: OfferingSearchRequest) -> None:
    transport = QueueTransport(response(document()), response(OFFERING_PAGE))
    await ServiceClient(ORIGIN, transport=transport).search_offerings(selector)
    assert [r.method for r in transport.requests] == ["GET", "POST"]
    assert json.loads(transport.requests[-1].body) == {"odp_version": "1.0", **selector.to_dict()}


@pytest.mark.parametrize(
    "kind,selector,allowed",
    [
        ("sorts", request(sort="unknown"), True),
        ("sorts", request(filters=[expression("wrong")]), False),
        ("sorts", request(refinements=["unknown"]), False),
        ("filters", request(refinements=["unknown"]), True),
        ("filters", request(sort="unknown"), False),
    ],
)
async def test_incomplete_by_kind(
    kind: str, selector: OfferingSearchRequest, allowed: bool
) -> None:
    transport = QueueTransport(
        response(document(kind)),
        response("", status=503, headers={"retry-after": "60"}),
        response(OFFERING_PAGE),
    )
    client = ServiceClient(ORIGIN, transport=transport)
    if allowed:
        await client.search_offerings(selector)
    else:
        with pytest.raises(AgentError):
            await client.search_offerings(selector)
    assert [r.method for r in transport.requests] == ["GET", "GET"] + (["POST"] if allowed else [])
    assert transport.requests[1].url == ORIGIN + "/" + kind


@pytest.mark.parametrize("disabled", [True, False])
async def test_retry_only_capability(disabled: bool) -> None:
    replies = [
        response(document("filters")),
        response("", status=429, headers={"retry-after": "0"}),
    ]
    if not disabled:
        replies.append(response(json.dumps({"odp_version": "1.0", "items": [SIZE]})))
    transport = QueueTransport(*replies, response(OFFERING_PAGE))
    client = ServiceClient(
        ORIGIN, transport=transport, retry_policy=ReadRetryPolicy(max_retries=0 if disabled else 3)
    )
    await client.search_offerings(request(filters=[expression(2)]))
    assert [r.method for r in transport.requests] == ["GET"] + ["GET"] * (1 if disabled else 2) + [
        "POST"
    ]
    assert all(r.url == ORIGIN + "/filters" for r in transport.requests[1:-1])


@pytest.mark.parametrize("allowed", [True, False])
async def test_effective_collection(allowed: bool) -> None:
    local = {**SIZE, "id": "local", "type": "decimal"}
    collection = {
        "id": "plants",
        "name": "Plants",
        "odp_version": "1.0",
        "search_capabilities": {"filters": {"inline": [local]}},
    }
    transport = QueueTransport(
        response(document(collection=True)),
        response(json.dumps(collection)),
        response(OFFERING_PAGE),
    )
    client = ServiceClient(ORIGIN, transport=transport)
    values = ["2.0", "3.00"] if allowed else ["2.0", "2.00"]
    selector = request(
        collection_id="plants",
        filters=[expression(values, "in", "local"), expression(1)],
        refinements=["local"],
        sort="smallest",
    )
    if allowed:
        await client.search_offerings(selector)
        assert json.loads(transport.requests[-1].body) == {
            "odp_version": "1.0",
            **selector.to_dict(),
        }
    else:
        with pytest.raises(AgentError):
            await client.search_offerings(selector)
    assert [r.method for r in transport.requests] == ["GET", "GET"] + (["POST"] if allowed else [])
    assert "/collections/plants?" in transport.requests[1].url


async def test_text_only_skips_capability_reads() -> None:
    transport = QueueTransport(
        response(document("filters", collection=True)), response(OFFERING_PAGE)
    )
    await ServiceClient(ORIGIN, transport=transport).search_offerings(
        request(collection_id="plants")
    )
    assert [r.method for r in transport.requests] == ["GET", "POST"]


async def test_known_unavailable_definition_is_rejected() -> None:
    collection = {
        "id": "plants",
        "name": "Plants",
        "odp_version": "1.0",
        "search_capabilities": {"filters": {"inline": [SIZE]}},
    }
    transport = QueueTransport(
        response(document(collection=True)), response(json.dumps(collection))
    )
    with pytest.raises(AgentError):
        await ServiceClient(ORIGIN, transport=transport).search_offerings(
            request(collection_id="plants", refinements=["size"])
        )
    assert [r.method for r in transport.requests] == ["GET", "GET"]


@pytest.mark.parametrize("sort,allowed", [("smallest", False), ("local", True)])
async def test_quarantined_sort_in_unresolved_collection(sort: str, allowed: bool) -> None:
    transport = QueueTransport(
        response(document("filters")),
        response("", status=503, headers={"retry-after": "60"}),
        response(OFFERING_PAGE),
    )
    client = ServiceClient(ORIGIN, transport=transport)
    selector = request(collection_id="plants", sort=sort)
    if allowed:
        await client.search_offerings(selector)
        assert json.loads(transport.requests[-1].body) == {
            "odp_version": "1.0",
            **selector.to_dict(),
        }
    else:
        with pytest.raises(AgentError):
            await client.search_offerings(selector)
    assert [r.method for r in transport.requests] == ["GET", "GET"] + (["POST"] if allowed else [])
    assert transport.requests[0].url == ORIGIN + "/.well-known/odp"
    assert transport.requests[1].url == ORIGIN + "/filters"
