"""Directory-to-Service federated Offering discovery."""

from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import dataclass, field
from typing import Protocol

from offering_protocol.agent.capabilities import SearchCapabilityCatalog, _value_key
from offering_protocol.agent.client import AgentError, ServiceClient, TraversalOptions
from offering_protocol.core import (
    FilterDefinition,
    Offering,
    OfferingSearchRequest,
    RefinementGroup,
    Representation,
)
from offering_protocol.directory import (
    DirectoryClient,
    DirectoryError,
    DirectoryRequestError,
    DirectoryService,
    Environment,
    IterationOptions,
    SearchRequest,
    TransportError,
)
from offering_protocol.directory.retry import ReadRetryPolicy, read_operation


class ServiceClientFactory(Protocol):
    def create(self, service: DirectoryService) -> ServiceClient: ...


class DefaultServiceClientFactory:
    def create(self, service: DirectoryService) -> ServiceClient:
        return ServiceClient(service.service_origin)


@dataclass(frozen=True, slots=True)
class FederatedSearchRequest:
    concurrency: int = 0
    max_offerings_per_service: int = 0
    max_services: int = 0
    offerings: OfferingSearchRequest = field(default_factory=OfferingSearchRequest)
    services: SearchRequest = field(default_factory=SearchRequest)


@dataclass(frozen=True, slots=True)
class DiscoveryEvent:
    service: DirectoryService
    offering: Offering | None = None
    issue: str | None = None
    code: str | None = None
    status: int | None = None


@dataclass(frozen=True, slots=True)
class ResolvedRefinement:
    definition: FilterDefinition
    group: RefinementGroup


@dataclass(frozen=True, slots=True)
class DiscoveryIssue:
    message: str
    code: str | None = None
    status: int | None = None
    filter_id: str | None = None


@dataclass(frozen=True, slots=True)
class ServiceSearchResult:
    service: DirectoryService
    offerings: tuple[Offering, ...] = ()
    refinements: tuple[ResolvedRefinement, ...] = ()
    issues: tuple[DiscoveryIssue, ...] = ()


class Agent:
    def __init__(
        self,
        environment: Environment = Environment.PRODUCTION,
        *,
        retry_policy: ReadRetryPolicy | None = None,
        directory: DirectoryClient | None = None,
        factory: ServiceClientFactory | None = None,
    ) -> None:
        self._retry_policy = retry_policy or ReadRetryPolicy()
        self._owns_directory = directory is None
        self.directory = directory or DirectoryClient(environment)
        self.factory = factory or DefaultServiceClientFactory()

    async def __aenter__(self) -> Agent:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._owns_directory:
            await self.directory.aclose()

    @property
    def environment(self) -> Environment:
        return self.directory.environment

    @read_operation
    async def search_offerings_across_services(
        self, request: FederatedSearchRequest
    ) -> list[DiscoveryEvent]:
        results = await self._search(request, resolve=False)
        events: list[DiscoveryEvent] = []
        for result in results:
            events.extend(DiscoveryEvent(result.service, item) for item in result.offerings)
            events.extend(
                DiscoveryEvent(
                    result.service, issue=issue.message, code=issue.code, status=issue.status
                )
                for issue in result.issues
            )
        return events

    @read_operation
    async def search_offering_results_across_services(
        self, request: FederatedSearchRequest
    ) -> list[ServiceSearchResult]:
        """Retain validated Service pages alongside continuation issues."""
        return await self._search(request, resolve=True)

    async def _search(
        self, request: FederatedSearchRequest, *, resolve: bool
    ) -> list[ServiceSearchResult]:
        maximum_services = _bounded(request.max_services, 10, 100, "max_services")
        maximum_offerings = _bounded(
            request.max_offerings_per_service, 10, 100, "max_offerings_per_service"
        )
        concurrency = _bounded(request.concurrency, 4, 16, "concurrency")
        try:
            services = await self.directory.collect_services(
                request.services,
                IterationOptions(max_items=maximum_services, max_pages=16),
            )
        except (DirectoryError, TransportError) as error:
            raise AgentError(
                f"ODP Directory failed: {error}",
                code=error.code,
                status=error.status if isinstance(error, DirectoryRequestError) else None,
            ) from error
        semaphore = asyncio.Semaphore(concurrency)

        async def search(service: DirectoryService) -> ServiceSearchResult:
            async with semaphore:
                try:
                    async with self.factory.create(service) as client:
                        return await _search_service(
                            client, service, request.offerings, maximum_offerings, resolve
                        )
                except Exception as error:
                    return ServiceSearchResult(service, issues=(_issue(error),))

        return await asyncio.gather(*(search(service) for service in services))


def _issue(error: Exception) -> DiscoveryIssue:
    if isinstance(error, AgentError):
        return DiscoveryIssue(str(error), error.code, error.status)
    return DiscoveryIssue(str(error))


async def _search_service(
    client: ServiceClient,
    service: DirectoryService,
    request: OfferingSearchRequest,
    maximum: int,
    resolve: bool,
) -> ServiceSearchResult:
    options = TraversalOptions(max_items=maximum, max_pages=16)
    search = _has_search(request)
    catalog = None
    if search:
        first, catalog = await client._search_offerings(request, Representation.TERSE)
    elif request.collection_id:
        first = await client.list_collection_offerings(
            request.collection_id, Representation.TERSE, request.limit
        )
    else:
        first = await client.list_offerings(Representation.TERSE, 0)
    items: list[Offering] = []
    issues: list[DiscoveryIssue] = []
    try:
        await client._append_offerings(first, options, items, federated=True)
    except Exception as error:
        issues.append(_issue(error))
    offerings = tuple(items)
    if not resolve or not search or not first.refinements:
        return ServiceSearchResult(service, offerings, issues=tuple(issues))
    resolved, rejected = _resolve_refinements(request, first.refinements, catalog)
    return ServiceSearchResult(service, offerings, resolved, (*issues, *rejected))


def _resolve_refinements(
    request: OfferingSearchRequest,
    groups: list[RefinementGroup],
    catalog: SearchCapabilityCatalog | None,
) -> tuple[tuple[ResolvedRefinement, ...], tuple[DiscoveryIssue, ...]]:
    catalog = catalog or SearchCapabilityCatalog()
    issues = [DiscoveryIssue(issue.message, issue.code, issue.status) for issue in catalog.issues]
    resolved: list[ResolvedRefinement] = []
    counts = Counter(group.filter_id for group in groups)
    for group in groups:
        key = group.filter_id
        definition = catalog.filters.get(key)
        if (
            key not in request.refinements
            or counts[key] != 1
            or not definition
            or not definition.refinable
        ):
            issues.append(
                DiscoveryIssue("Unexpected, ambiguous or unavailable refinement", filter_id=key)
            )
            continue
        try:
            values = {_value_key(definition.filter_type, bucket.value) for bucket in group.values}
            if len(values) != len(group.values):
                raise ValueError("Duplicate refinement value")
        except ValueError:
            issues.append(DiscoveryIssue("Invalid or duplicate refinement value", filter_id=key))
            continue
        resolved.append(ResolvedRefinement(definition, group))
    return tuple(resolved), tuple(issues)


def _has_search(request: OfferingSearchRequest) -> bool:
    return bool(
        request.query
        or request.filters
        or request.include_descendants
        or request.sort
        or request.refinements
    )


def _bounded(value: int, fallback: int, maximum: int, name: str) -> int:
    result = fallback if value == 0 else value
    if not 1 <= result <= maximum:
        raise AgentError(f"{name} must be from 1 through {maximum}")
    return result
