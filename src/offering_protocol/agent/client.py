"""Agent-side ODP Service client."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from enum import StrEnum
from typing import TYPE_CHECKING, cast
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit
from uuid import uuid4

from offering_protocol.agent.cache import (
    AsyncCache,
    Cache,
    CacheFallbacks,
    CacheRecord,
    CacheRequest,
    CacheResource,
    CacheScope,
    _cache_digest,
    _cache_scope,
    _CacheAccess,
    utc_now,
)
from offering_protocol.core import (
    VERSION,
    Collection,
    CollectionSearchRequest,
    Offering,
    OfferingPage,
    OfferingSearchRequest,
    Operation,
    Page,
    ProblemDetails,
    Representation,
    ServiceDocument,
    build_operation_url,
    derive_service_origin,
    parse_agent_service_document,
    parse_collection_search_request,
    parse_offering_search_request,
    resolve_continuation,
)
from offering_protocol.core import (
    parse_agent_collection as parse_agent_collection_strict,
)
from offering_protocol.core import (
    parse_agent_collection_page as parse_agent_collection_page_strict,
)
from offering_protocol.core import (
    parse_agent_offering as parse_agent_offering_strict,
)
from offering_protocol.core import (
    parse_agent_offering_page as parse_agent_offering_page_strict,
)
from offering_protocol.core import (
    parse_problem_response as parse_problem_response_strict,
)
from offering_protocol.core.validation import _agent_body, _nesting_depth
from offering_protocol.directory.retry import ReadRetryPolicy, read_operation, read_scope, send_read
from offering_protocol.directory.transport import (
    HttpRequest,
    HttpResponse,
    HttpxTransport,
    Transport,
    TransportError,
)

if TYPE_CHECKING:
    from offering_protocol.agent.capabilities import SearchCapabilityCatalog
    from offering_protocol.agent.details import OfferingDetails, ResolvedAction

MEDIA_TYPE = "application/odp+json"
_MAXIMUM_DOCUMENT_BYTES = 65_536
_MAXIMUM_RESOURCE_BYTES = 524_288
_MAXIMUM_PROBLEM_BYTES = 16_384
_MAXIMUM_REDIRECTS = 5
# ERR-21: a Service Document nests no deeper than 8 containers, every other ODP document 16.
_MAXIMUM_DOCUMENT_DEPTH = 8
_MAXIMUM_DEPTH = 16


class Freshness(StrEnum):
    FETCHED = "fetched"
    FRESH = "fresh"
    REVALIDATED = "revalidated"


@dataclass(frozen=True, slots=True)
class Inspection:
    document: ServiceDocument
    final_url: str
    freshness: Freshness
    requested_url: str
    service_origin: str


@dataclass(frozen=True, slots=True)
class TraversalOptions:
    max_items: int = 10_000
    max_pages: int = 16


class AgentError(RuntimeError):
    """Base error for Service discovery operations."""

    def __init__(self, message: str, *, code: str | None = None, status: int | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.status = status


class UnsupportedOperationError(AgentError):
    def __init__(self, operation: Operation) -> None:
        super().__init__(f"ODP Service does not advertise {operation.value}")
        self.operation = operation


class ServiceRequestError(AgentError):
    def __init__(self, status: int, message: str, headers: dict[str, str]) -> None:
        super().__init__(f"ODP request failed with HTTP {status}: {message}")
        self.status = status
        self.headers = headers


@dataclass(frozen=True, slots=True)
class _FetchedResponse:
    body: bytes
    final_url: str
    freshness: Freshness


class _Route:
    """Keep the redirect lifetime independent of the target representation."""

    def __init__(
        self, method: str, url: str, cached: CacheRecord | None, now: datetime, shared: bool
    ) -> None:
        self.method = method
        self.url = url
        self.now = now
        self.shared = shared
        self.expires: datetime | None = None
        self.store = True
        self.cached = cached
        if cached is not None:
            if not cached.final_url:
                self.cached = replace(cached, final_url=url)
            elif cached.final_url != url or cached.redirect_expires is not None:
                if not cached.final_method or derive_service_origin(
                    cached.final_url
                ) != derive_service_origin(url):
                    self.cached = None
                elif cached.redirect_expires and now < cached.redirect_expires:
                    self.url = cached.final_url
                    self.method = cached.final_method
                    self.expires = cached.redirect_expires

    def match(self) -> CacheRecord | None:
        record = self.cached
        if (
            record
            and record.final_url == self.url
            and (record.final_method or self.method) == self.method
        ):
            return record
        return None

    def validators(self) -> dict[str, str]:
        headers: dict[str, str] = {}
        record = self.match()
        if record and self.method == "GET":
            if record.etag:
                headers["if-none-match"] = record.etag
            if record.last_modified:
                headers["if-modified-since"] = record.last_modified
        return headers

    def follow(self, url: str, response: HttpResponse) -> None:
        headers = response.headers
        if _storage_forbidden(headers, shared=self.shared) or not _supported_vary(headers):
            self.store = False
            self.cached = None
        expiry = _expiration(headers, timedelta(), self.now, shared=self.shared)
        self.expires = min(self.expires or expiry, expiry)
        self.url = url
        if response.status in {301, 302, 303}:
            self.method = "GET"


class ServiceClient:
    def __init__(
        self,
        service_url: str,
        *,
        retry_policy: ReadRetryPolicy | None = None,
        accept_language: str | None = None,
        allow_local_network: bool = False,
        async_cache: AsyncCache | None = None,
        cache: Cache | None = None,
        cache_fallbacks: CacheFallbacks | None = None,
        cache_partition: str | None = None,
        supporting_transport: Transport | None = None,
        transport: Transport | None = None,
    ) -> None:
        self._retry_policy = retry_policy or ReadRetryPolicy()
        self.service_origin = derive_service_origin(service_url)
        self._accept_language = accept_language
        self._allow_local_network = allow_local_network
        self._cache = _CacheAccess(cache, async_cache)
        self._cache_fallbacks = cache_fallbacks or CacheFallbacks()
        self._continuation_fallbacks: dict[tuple[CacheResource, str], timedelta] = {}
        if cache_partition is not None:
            self._catalog_scope = _cache_scope("catalog", cache_partition)
        elif transport is not None:
            self._catalog_scope = _cache_scope("catalog-client", uuid4().hex)
        else:
            self._catalog_scope = CacheScope()
        self._supporting_scope = (
            CacheScope()
            if supporting_transport is None
            else _cache_scope("supporting-client", uuid4().hex)
        )
        self._owns_transport = transport is None
        self._transport = transport or HttpxTransport(allow_local_network=allow_local_network)
        self._owns_supporting_transport = supporting_transport is None
        self._supporting_transport = (
            supporting_transport
            if supporting_transport is not None
            else HttpxTransport(allow_local_network=allow_local_network)
        )

    async def __aenter__(self) -> ServiceClient:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        try:
            if self._owns_transport:
                await self._transport.aclose()
        finally:
            if self._owns_supporting_transport:
                await self._supporting_transport.aclose()

    @read_operation
    async def inspect(self) -> Inspection:
        requested_url = f"{self.service_origin}/.well-known/odp"
        response = await self._request_cached(
            "GET",
            requested_url,
            b"",
            _MAXIMUM_DOCUMENT_BYTES,
            self._cache_fallbacks.service_document,
            parse_agent_service_document,
            _MAXIMUM_DOCUMENT_DEPTH,
            resource=CacheResource.SERVICE_DOCUMENT,
        )
        return Inspection(
            document=parse_agent_service_document(response.body),
            final_url=response.final_url,
            freshness=response.freshness,
            requested_url=requested_url,
            service_origin=self.service_origin,
        )

    @read_operation
    async def get_offering_details(self, identifier: str) -> OfferingDetails:
        from offering_protocol.agent.details import get_offering_details

        return await get_offering_details(self, identifier)

    async def resolve_action(self, offering_id: str, action_id: str) -> ResolvedAction:
        from offering_protocol.agent.details import resolve_action

        async with read_scope(
            ReadRetryPolicy(max_retries=0, timeout_seconds=self._retry_policy.timeout_seconds)
        ):
            return await resolve_action(self, offering_id, action_id)

    @read_operation
    async def get_collection_search_capabilities(self, identifier: str) -> SearchCapabilityCatalog:
        from offering_protocol.agent.capabilities import get_collection_search_capabilities

        return await get_collection_search_capabilities(self, identifier)

    @read_operation
    async def get_offering_search_capabilities(
        self, collection_id: str | None = None
    ) -> SearchCapabilityCatalog:
        from offering_protocol.agent.capabilities import get_offering_search_capabilities

        return await get_offering_search_capabilities(self, collection_id)

    @read_operation
    async def list_collections(
        self, representation: Representation = Representation.TERSE, limit: int = 0
    ) -> Page[Collection]:
        body = await self._get_page(Operation.LIST_COLLECTIONS, None, representation, limit)
        return parse_collection_page(body)

    @read_operation
    async def get_collection(self, identifier: str) -> Collection:
        body = await self._get_page(Operation.GET_COLLECTION, identifier, Representation.FULL, 0)
        return parse_collection(body)

    @read_operation
    async def search_collections(
        self,
        request: CollectionSearchRequest,
        representation: Representation = Representation.TERSE,
    ) -> Page[Collection]:
        body, _ = await self._post_search(
            Operation.SEARCH_COLLECTIONS, request.to_dict(), representation
        )
        return parse_collection_page(body)

    @read_operation
    async def list_offerings(
        self, representation: Representation = Representation.TERSE, limit: int = 0
    ) -> OfferingPage[Offering]:
        body = await self._get_page(Operation.LIST_OFFERINGS, None, representation, limit)
        return parse_offering_page(body)

    @read_operation
    async def list_collection_offerings(
        self,
        collection_id: str,
        representation: Representation = Representation.TERSE,
        limit: int = 0,
    ) -> OfferingPage[Offering]:
        body = await self._get_page(
            Operation.LIST_COLLECTION_OFFERINGS, collection_id, representation, limit
        )
        return parse_offering_page(body)

    @read_operation
    async def get_offering(self, identifier: str) -> Offering:
        body = await self._get_page(Operation.GET_OFFERING, identifier, Representation.FULL, 0)
        return parse_offering(body)

    @read_operation
    async def search_offerings(
        self,
        request: OfferingSearchRequest,
        representation: Representation = Representation.TERSE,
    ) -> OfferingPage[Offering]:
        from offering_protocol.agent.agent import _resolve_refinements

        page, catalog = await self._search_offerings(request, representation)
        resolved, _ = _resolve_refinements(request, page.refinements, catalog)
        return page.model_copy(update={"refinements": [entry.group for entry in resolved]})

    async def _search_offerings(
        self, request: OfferingSearchRequest, representation: Representation
    ) -> tuple[OfferingPage[Offering], SearchCapabilityCatalog | None]:
        body, catalog = await self._post_search(
            Operation.SEARCH_OFFERINGS, request.to_dict(), representation
        )
        return parse_offering_page(body), catalog

    @read_operation
    async def continue_collections(self, next_reference: str) -> Page[Collection]:
        target = resolve_continuation(next_reference, self.service_origin)
        resource = CacheResource.COLLECTION_CONTINUATION
        fallback = self._continuation_fallbacks.get(
            (resource, target), self._cache_fallbacks.search
        )
        response = await self._request_cached(
            "GET",
            target,
            b"",
            _MAXIMUM_RESOURCE_BYTES,
            fallback,
            parse_collection_page,
            resource=resource,
        )
        self._remember_continuation(response.body, resource, fallback)
        return parse_collection_page(response.body)

    @read_operation
    async def continue_offerings(self, next_reference: str) -> OfferingPage[Offering]:
        target = resolve_continuation(next_reference, self.service_origin)
        resource = CacheResource.OFFERING_CONTINUATION
        fallback = self._continuation_fallbacks.get(
            (resource, target), self._cache_fallbacks.search
        )
        response = await self._request_cached(
            "GET",
            target,
            b"",
            _MAXIMUM_RESOURCE_BYTES,
            fallback,
            parse_offering_page,
            resource=resource,
        )
        self._remember_continuation(response.body, resource, fallback)
        return parse_offering_page(response.body)

    @read_operation
    async def list_all_collections(
        self,
        representation: Representation = Representation.TERSE,
        limit: int = 0,
        options: TraversalOptions | None = None,
    ) -> list[Collection]:
        maximum_items, maximum_pages = _traversal_bounds(options or TraversalOptions())
        page = await self.list_collections(representation, limit)
        result: list[Collection] = []
        for page_number in range(maximum_pages):
            result.extend(page.items[: maximum_items - len(result)])
            if len(result) == maximum_items or not page.next:
                break
            if page_number + 1 < maximum_pages:
                page = await self.continue_collections(page.next)
        return result

    @read_operation
    async def list_all_offerings(
        self,
        representation: Representation = Representation.TERSE,
        limit: int = 0,
        options: TraversalOptions | None = None,
    ) -> list[Offering]:
        resolved_options = options or TraversalOptions()
        _traversal_bounds(resolved_options)
        page = await self.list_offerings(representation, limit)
        return await self._collect_offerings(page, resolved_options)

    @read_operation
    async def search_all_offerings(
        self,
        request: OfferingSearchRequest,
        representation: Representation = Representation.TERSE,
        options: TraversalOptions | None = None,
    ) -> list[Offering]:
        resolved_options = options or TraversalOptions()
        _traversal_bounds(resolved_options)
        page = await self.search_offerings(request, representation)
        return await self._collect_offerings(page, resolved_options)

    async def _collect_offerings(
        self, page: OfferingPage[Offering], options: TraversalOptions
    ) -> list[Offering]:
        result: list[Offering] = []
        await self._append_offerings(page, options, result)
        return result

    async def _append_offerings(
        self,
        page: OfferingPage[Offering],
        options: TraversalOptions,
        result: list[Offering],
        *,
        federated: bool = False,
    ) -> None:
        maximum_items, maximum_pages = _traversal_bounds(options)
        for page_number in range(maximum_pages):
            result.extend(page.items[: maximum_items - len(result)])
            if len(result) == maximum_items or not page.next:
                break
            if page_number + 1 < maximum_pages:
                page = await self.continue_offerings(page.next)
                if federated and page.refinements:
                    raise AgentError("Offering continuation must omit refinements")

    async def _get_page(
        self,
        operation: Operation,
        identifier: str | None,
        representation: Representation,
        limit: int,
    ) -> bytes:
        inspection = await self._require_operation(operation)
        target = build_operation_url(
            inspection.document.http.endpoint_base,
            operation,
            self.service_origin,
            identifier,
        )
        query = {"representation": representation.value}
        if limit:
            query["limit"] = str(limit)
        target = _append_query(target, query)
        fallback = (
            self._cache_fallbacks.collection
            if operation
            in {
                Operation.GET_COLLECTION,
                Operation.LIST_COLLECTIONS,
                Operation.SEARCH_COLLECTIONS,
            }
            else self._cache_fallbacks.offering
        )
        parser = _operation_parser(operation)
        resource = {
            Operation.GET_COLLECTION: CacheResource.COLLECTION,
            Operation.GET_OFFERING: CacheResource.OFFERING,
            Operation.LIST_COLLECTIONS: CacheResource.COLLECTION_LIST,
            Operation.LIST_COLLECTION_OFFERINGS: CacheResource.OFFERING_LIST,
            Operation.LIST_OFFERINGS: CacheResource.OFFERING_LIST,
        }[operation]
        response = await self._request_cached(
            "GET", target, b"", _MAXIMUM_RESOURCE_BYTES, fallback, parser, resource=resource
        )
        if operation not in {Operation.GET_COLLECTION, Operation.GET_OFFERING}:
            continuation = (
                CacheResource.COLLECTION_CONTINUATION
                if operation is Operation.LIST_COLLECTIONS
                else CacheResource.OFFERING_CONTINUATION
            )
            self._remember_continuation(response.body, continuation, fallback)
        return response.body

    async def _post_search(
        self, operation: Operation, value: Mapping[str, object], representation: Representation
    ) -> tuple[bytes, SearchCapabilityCatalog | None]:
        body = json.dumps({"odp_version": VERSION, **value}, separators=(",", ":")).encode()
        parser = (
            parse_collection_search_request
            if operation is Operation.SEARCH_COLLECTIONS
            else parse_offering_search_request
        )
        parsed = parser(body)
        inspection = await self._require_operation(operation)
        catalog = None
        if isinstance(parsed, OfferingSearchRequest) and (
            parsed.filters or parsed.refinements or parsed.sort
        ):
            from offering_protocol.agent.capabilities import _validate_search

            catalog = await _validate_search(self, inspection, parsed)
        target = build_operation_url(
            inspection.document.http.endpoint_base, operation, self.service_origin, None
        )
        target = _append_query(target, {"representation": representation.value})
        fallback = self._cache_fallbacks.search
        response = await self._request_cached(
            "POST",
            target,
            body,
            _MAXIMUM_RESOURCE_BYTES,
            fallback,
            _operation_parser(operation),
            resource=(
                CacheResource.COLLECTION_SEARCH
                if operation is Operation.SEARCH_COLLECTIONS
                else CacheResource.OFFERING_SEARCH
            ),
        )
        continuation = (
            CacheResource.COLLECTION_CONTINUATION
            if operation is Operation.SEARCH_COLLECTIONS
            else CacheResource.OFFERING_CONTINUATION
        )
        self._remember_continuation(response.body, continuation, fallback)
        return response.body, catalog

    def _remember_continuation(
        self, body: bytes, resource: CacheResource, fallback: timedelta
    ) -> None:
        reference = json.loads(body).get("next")
        if reference:
            target = resolve_continuation(reference, self.service_origin)
            self._continuation_fallbacks[(resource, target)] = fallback

    async def _require_operation(self, operation: Operation) -> Inspection:
        inspection = await self.inspect()
        if not any(item.name is operation for item in inspection.document.operations):
            raise UnsupportedOperationError(operation)
        return inspection

    async def _request_cached(
        self,
        method: str,
        target: str,
        body: bytes,
        maximum_bytes: int,
        fallback: timedelta,
        parser: object,
        maximum_depth: int = _MAXIMUM_DEPTH,
        *,
        resource: CacheResource,
    ) -> _FetchedResponse:
        request = self._cache_request(
            self._catalog_scope,
            resource,
            method,
            target,
            self._accept_language or "",
            body,
            fallback,
        )
        shared = request.scope.partition is None
        cached = await self._cache.get(request)
        now = utc_now()
        route = _Route(method, target, cached, now, shared)
        cached = route.match()
        if cached is not None and now < cached.expires:
            return _FetchedResponse(cached.body, route.url, Freshness.FRESH)
        response = await self._request_raw(route, body, maximum_bytes)
        final_url = route.url
        if response.status == 304:
            return await self._revalidate(request, route, response.headers, fallback)
        response = _consume(response, maximum_bytes, maximum_depth)
        _invoke_parser(parser, response.body)
        if route.store and _cacheable(method, response.headers, fallback, shared=shared):
            await self._cache.set(
                request,
                CacheRecord(
                    body=response.body,
                    etag=response.headers.get("etag"),
                    expires=_expiration(response.headers, fallback, now, shared=shared),
                    final_url=final_url,
                    last_modified=response.headers.get("last-modified"),
                    status=response.status,
                    final_method=route.method,
                    redirect_expires=route.expires,
                    stored=now,
                ),
            )
        else:
            await self._cache.delete(request)
        return _FetchedResponse(response.body, final_url, Freshness.FETCHED)

    async def _revalidate(
        self,
        request: CacheRequest,
        route: _Route,
        headers: dict[str, str],
        fallback: timedelta,
    ) -> _FetchedResponse:
        now, final_url = route.now, route.url
        cached = route.match()
        if cached is None or not route.validators():
            await self._cache.delete(request)
            raise AgentError("ODP response returned 304 without a cached representation")
        etag = headers.get("etag")
        if etag is not None and etag != cached.etag:
            await self._cache.delete(request)
            raise AgentError("ODP 304 confirmed an ETag the cache does not hold")
        shared = request.scope.partition is None
        if not _supported_vary(headers) or _storage_forbidden(headers, shared=shared):
            await self._cache.delete(request)
            return _FetchedResponse(cached.body, final_url, Freshness.REVALIDATED)
        lifetime = cached.expires - cached.stored
        expires = (
            _expiration(headers, fallback, now, shared=shared)
            if _has_freshness(headers, shared=shared)
            else now + max(lifetime, timedelta())
        )
        await self._cache.set(
            request,
            replace(
                cached,
                expires=expires,
                final_url=final_url,
                redirect_expires=route.expires,
                final_method=route.method,
                last_modified=headers.get("last-modified", cached.last_modified),
                stored=now,
            ),
        )
        return _FetchedResponse(cached.body, final_url, Freshness.REVALIDATED)

    async def _request_raw(self, route: _Route, body: bytes, maximum_bytes: int) -> HttpResponse:
        redirect_origin = derive_service_origin(route.url)
        for redirects in range(_MAXIMUM_REDIRECTS + 1):
            method, target = route.method, route.url
            if method == "GET":
                body = b""
            headers = {"accept": MEDIA_TYPE, **route.validators()}
            if self._accept_language:
                headers["accept-language"] = self._accept_language
            if body:
                headers["content-type"] = MEDIA_TYPE
            try:
                response = await send_read(
                    self._transport,
                    HttpRequest(
                        method, target, headers, body, maximum_response_bytes=maximum_bytes
                    ),
                    self._retry_policy,
                )
            except TransportError as error:
                raise AgentError(f"ODP Service request failed: {error}", code=error.code) from error
            if response.status not in {301, 302, 303, 307, 308}:
                return response
            if redirects == _MAXIMUM_REDIRECTS:
                raise AgentError("ODP response exceeded five redirects")
            location = response.headers.get("location")
            if location is None:
                raise AgentError("ODP redirect omitted Location")
            next_target = urljoin(target, location)
            if derive_service_origin(next_target) != redirect_origin:
                raise AgentError("ODP redirect changed Service origin")
            route.follow(next_target, response)
        raise AgentError("ODP response exceeded its redirect limit")  # pragma: no cover

    async def _linked_odp(
        self, target: str, fallback: timedelta, parser: object, resource: CacheResource
    ) -> bytes:
        response = await self._request_cached(
            "GET", target, b"", _MAXIMUM_RESOURCE_BYTES, fallback, parser, resource=resource
        )
        return response.body

    async def _supporting_json(
        self,
        target: str,
        resource_class: CacheResource,
        accept: str,
        media_types: set[str],
        maximum_bytes: int,
        maximum_depth: int | None = None,
    ) -> dict[str, object]:
        response = await self._supporting_document(
            target, resource_class, accept, media_types, maximum_bytes, maximum_depth
        )
        return _decode_json_object(response.body)

    async def _supporting_document(
        self,
        target: str,
        resource_class: CacheResource,
        accept: str,
        media_types: set[str],
        maximum_bytes: int,
        maximum_depth: int | None = None,
    ) -> _FetchedResponse:
        fallback = (
            self._cache_fallbacks.attribute_schema
            if resource_class
            in {CacheResource.ATTRIBUTE_SCHEMA, CacheResource.ACTION_REQUEST_SCHEMA}
            else timedelta()
        )
        current = target
        if not _is_https_url(current):
            raise AgentError("ODP supporting document URL must use HTTPS")
        request = self._cache_request(
            self._supporting_scope, resource_class, "GET", target, accept, b"", fallback
        )
        shared = request.scope.partition is None
        cached = await self._cache.get(request)
        now = utc_now()
        route = _Route("GET", target, cached, now, shared)
        cached = route.match()
        if cached is not None and now < cached.expires:
            return _FetchedResponse(cached.body, route.url, Freshness.FRESH)
        visited: set[str] = set()
        for redirects in range(_MAXIMUM_REDIRECTS + 1):
            current = route.url
            if current in visited:
                raise AgentError("ODP supporting document contains a redirect loop")
            visited.add(current)
            try:
                response = await send_read(
                    self._supporting_transport,
                    HttpRequest(
                        "GET",
                        current,
                        {"accept": accept, **route.validators()},
                        maximum_response_bytes=maximum_bytes,
                    ),
                    self._retry_policy,
                )
            except TransportError as error:
                raise AgentError(
                    f"ODP supporting document request failed: {error}", code=error.code
                ) from error
            if response.status in {301, 302, 303, 307, 308}:
                if redirects == _MAXIMUM_REDIRECTS:
                    raise AgentError("ODP supporting document exceeded five redirects")
                location = response.headers.get("location")
                if location is None:
                    raise AgentError("ODP supporting document redirect omitted Location")
                target_url = urljoin(current, location)
                if not _is_https_url(target_url):
                    raise AgentError("ODP supporting document redirect must use HTTPS")
                if derive_service_origin(target_url) != derive_service_origin(current):
                    raise AgentError(
                        "ODP supporting document redirect must remain on the same origin"
                    )
                route.follow(target_url, response)
                continue
            if response.status == 304:
                return await self._revalidate(request, route, response.headers, fallback)
            if not 200 <= response.status < 300:
                raise ServiceRequestError(
                    response.status,
                    f"ODP supporting document returned HTTP {response.status}",
                    response.headers,
                )
            if len(response.body) > maximum_bytes:
                raise AgentError(
                    "ODP supporting document exceeds its byte limit", code="RESPONSE_LIMIT_EXCEEDED"
                )
            content_type = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
            if content_type not in media_types:
                raise AgentError("ODP supporting document has an unsupported media type")
            if maximum_depth is not None:
                _require_depth(response.body, maximum_depth, "ODP supporting document")
            _decode_json_object(response.body)
            if route.store and _cacheable("GET", response.headers, fallback, shared=shared):
                await self._cache.set(
                    request,
                    CacheRecord(
                        body=response.body,
                        etag=response.headers.get("etag"),
                        expires=_expiration(response.headers, fallback, now, shared=shared),
                        final_url=current,
                        last_modified=response.headers.get("last-modified"),
                        status=response.status,
                        final_method=route.method,
                        redirect_expires=route.expires,
                        stored=now,
                    ),
                )
            else:
                await self._cache.delete(request)
            return _FetchedResponse(response.body, current, Freshness.FETCHED)
        raise AgentError("ODP supporting document exceeded its redirect limit")  # pragma: no cover

    def _cache_request(
        self,
        scope: CacheScope,
        resource: CacheResource,
        method: str,
        target: str,
        variant: str,
        body: bytes,
        fallback: timedelta,
    ) -> CacheRequest:
        return CacheRequest(
            _cache_digest(
                (
                    scope.partition,
                    resource,
                    self._allow_local_network,
                    method,
                    target,
                    variant,
                    hashlib.sha256(body).hexdigest(),
                    str(fallback),
                )
            ),
            resource,
            scope,
        )


def _invoke_parser(parser: object, body: bytes) -> None:
    if not callable(parser):
        raise TypeError("ODP parser is not callable")
    try:
        parser(body)
    except ValueError as error:
        raise AgentError(str(error)) from error


def _operation_parser(operation: Operation) -> object:
    if operation is Operation.GET_COLLECTION:
        return parse_collection
    if operation is Operation.GET_OFFERING:
        return parse_offering
    if operation in {Operation.LIST_COLLECTIONS, Operation.SEARCH_COLLECTIONS}:
        return parse_collection_page
    return parse_offering_page


def parse_collection(data: bytes | str) -> Collection:
    return parse_agent_collection_strict(data)


def parse_offering(data: bytes | str) -> Offering:
    return parse_agent_offering_strict(data)


def parse_collection_page(data: bytes | str) -> Page[Collection]:
    return parse_agent_collection_page_strict(data)


def parse_offering_page(data: bytes | str) -> OfferingPage[Offering]:
    return parse_agent_offering_page_strict(data)


def parse_problem_response(data: bytes | str, status: int) -> ProblemDetails:
    return parse_problem_response_strict(_agent_body(data, "problem"), status)


def _append_query(target: str, values: dict[str, str]) -> str:
    parts = urlsplit(target)
    query = dict(parse_qsl(parts.query, keep_blank_values=True))
    query.update(values)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))


def _is_https_url(value: str) -> bool:
    parsed = urlsplit(value)
    return parsed.scheme == "https" and parsed.hostname is not None


def _decode_json_object(data: bytes) -> dict[str, object]:
    try:
        value = json.loads(data)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise AgentError(f"ODP supporting document is invalid JSON: {error}") from error
    except RecursionError as error:
        raise AgentError("ODP supporting document is nested too deeply") from error
    if not isinstance(value, dict) or any(not isinstance(key, str) for key in value):
        raise AgentError("ODP supporting document must be a JSON object")
    return cast(dict[str, object], value)


def _consume(response: HttpResponse, maximum_bytes: int, maximum_depth: int) -> HttpResponse:
    if not 200 <= response.status < 300:
        raise ServiceRequestError(response.status, _problem_message(response), response.headers)
    if len(response.body) > maximum_bytes:
        raise AgentError("ODP response exceeds its byte limit", code="RESPONSE_LIMIT_EXCEEDED")
    content_type = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
    if content_type != MEDIA_TYPE:
        raise AgentError(f"ODP response must use {MEDIA_TYPE}")
    _require_depth(response.body, maximum_depth, "ODP response")
    return response


def _problem_message(response: HttpResponse) -> str:
    """Describes a refused request, reading the body only within the Problem Details limit.

    ERR-21 budgets a Problem Details response at 16,384 bytes, so a larger body is not a Problem
    Details document this Agent will read. The HTTP status still describes the failure, which is
    why an oversized error body reports the status rather than a byte-limit error.
    """
    if len(response.body) > _MAXIMUM_PROBLEM_BYTES:
        return f"ODP request failed with HTTP {response.status}"
    try:
        problem = parse_problem_response(response.body, response.status)
    except ValueError:
        return response.body.decode(errors="replace")
    return problem.detail or problem.title


def _require_depth(body: bytes, maximum: int, subject: str) -> None:
    """Rejects a document nested deeper than ERR-21 allows.

    A malformed body is left alone here so the document parser reports it in its own words. Depth
    is counted the way ERR-18 measures it, from the top-level value, and the walk keeps its own
    stack: a recursive one would exhaust the interpreter on exactly the documents this limit exists
    to refuse.
    """
    try:
        value = json.loads(body)
    except (RecursionError, UnicodeDecodeError, ValueError):
        return
    if _nesting_depth(value) > maximum:
        raise AgentError(f"{subject} exceeds its nesting-depth limit")


def _traversal_bounds(options: TraversalOptions) -> tuple[int, int]:
    if not 1 <= options.max_items <= 10_000 or not 1 <= options.max_pages <= 16:
        raise AgentError("traversal exceeds 10000 items or 16 pages")
    return options.max_items, options.max_pages


def _cache_directives(headers: dict[str, str]) -> dict[str, str]:
    result: dict[str, str] = {}
    for value in headers.get("cache-control", "").split(","):
        value = value.strip()
        if value:
            name, _, setting = value.partition("=")
            result[name.strip().lower()] = setting.strip().strip('"')
    return result


def _storage_forbidden(headers: dict[str, str], *, shared: bool) -> bool:
    directives = _cache_directives(headers)
    return "no-store" in directives or (shared and "private" in directives)


def _has_freshness(headers: dict[str, str], *, shared: bool) -> bool:
    directives = _cache_directives(headers)
    return (
        bool({"max-age", "no-cache", "no-store"} & directives.keys())
        or (shared and "s-maxage" in directives)
        or "expires" in headers
    )


def _supported_vary(headers: dict[str, str]) -> bool:
    vary = {value.strip().lower() for value in headers.get("vary", "").split(",") if value.strip()}
    return vary <= {"accept", "accept-language", "content-type"}


def _cacheable(
    method: str, headers: dict[str, str], fallback: timedelta, *, shared: bool = False
) -> bool:
    if not _supported_vary(headers) or _storage_forbidden(headers, shared=shared):
        return False
    directives = _cache_directives(headers)
    explicit = (
        "max-age" in directives or (shared and "s-maxage" in directives) or "expires" in headers
    )
    return (method == "GET" and (fallback > timedelta() or "no-cache" in directives)) or explicit


def _expiration(
    headers: dict[str, str], fallback: timedelta, now: datetime, *, shared: bool = False
) -> datetime:
    directives = _cache_directives(headers)
    if "no-cache" in directives:
        return now
    shared_age = shared and "s-maxage" in directives
    try:
        duration = max(
            0,
            int(directives["s-maxage" if shared_age else "max-age"])
            - max(0, int(headers.get("age", "0"))),
        )
        return now + timedelta(seconds=duration)
    except (KeyError, OverflowError, ValueError):
        if shared_age:
            return now
    if "expires" in headers:
        # RFC 9111 5.3: an `Expires` a cache cannot read -- "0" above all -- names a time in the
        # past, so an unreadable one expires the entry instead of granting it the fallback
        # lifetime. A date written with the "-0000" zone parses to a naive value, which cannot be
        # compared with the aware clock this cache keeps, so it is read as the UTC it means.
        try:
            expires = parsedate_to_datetime(headers["expires"])
        except (TypeError, ValueError):
            return now
        return expires if expires.tzinfo is not None else expires.replace(tzinfo=UTC)
    return now + fallback
