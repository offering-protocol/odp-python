"""Directory-to-Service federated Offering discovery."""

from __future__ import annotations

import asyncio
import re
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Protocol

from offering_protocol.agent.client import AgentError, ServiceClient, TraversalOptions
from offering_protocol.core import (
    FilterDefinition,
    FilterType,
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
        directory: DirectoryClient | None = None,
        factory: ServiceClientFactory | None = None,
    ) -> None:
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
    first = (
        await client.search_offerings(request, Representation.TERSE)
        if search
        else await client.list_offerings(Representation.TERSE, 0)
    )
    items: list[Offering] = []
    issues: list[DiscoveryIssue] = []
    try:
        await client._append_offerings(first, options, items, federated=True)
    except Exception as error:
        issues.append(_issue(error))
    offerings = tuple(items)
    if not resolve or not search or not first.refinements:
        return ServiceSearchResult(service, offerings, issues=tuple(issues))
    try:
        catalog = await client.get_offering_search_capabilities(request.collection_id or None)
    except (AgentError, ValueError) as error:
        issues.append(_issue(error))
        return ServiceSearchResult(service, offerings, issues=tuple(issues))
    issues.extend(
        DiscoveryIssue(issue.message, issue.code, issue.status) for issue in catalog.issues
    )
    resolved: list[ResolvedRefinement] = []
    counts = Counter(group.filter_id for group in first.refinements)
    for group in first.refinements:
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
    return ServiceSearchResult(service, offerings, tuple(resolved), tuple(issues))


def _value_key(kind: FilterType, value: object) -> object:
    if (
        (kind is FilterType.STRING and isinstance(value, str))
        or (kind is FilterType.BOOLEAN and isinstance(value, bool))
        or (kind is FilterType.INTEGER and type(value) is int)
        or (kind is FilterType.NUMBER and type(value) in (int, float))
    ):
        return value
    if isinstance(value, str):
        if kind is FilterType.DECIMAL and re.fullmatch(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?", value):
            return Decimal(value)
        if kind is FilterType.DATE and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
            return date.fromisoformat(value)
        if kind is FilterType.DATE_TIME:
            match = re.fullmatch(
                r"(\d{4}-\d\d-\d\d[Tt]\d\d:\d\d:\d\d)(\.\d+)?([Zz]|[+-]\d\d:[0-5]\d)", value
            )
            if match:
                instant = datetime.fromisoformat(match[1] + match[3].upper())
                return instant, Decimal(match[2] or "0")
    raise ValueError("Incompatible refinement value")


def _has_search(request: OfferingSearchRequest) -> bool:
    return bool(
        request.query
        or request.filters
        or request.include_descendants
        or request.sort
        or request.refinements
        or request.collection_id
    )


def _bounded(value: int, fallback: int, maximum: int, name: str) -> int:
    result = fallback if value == 0 else value
    if not 1 <= result <= maximum:
        raise AgentError(f"{name} must be from 1 through {maximum}")
    return result
