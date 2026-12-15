"""Agent-side representation caching."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Protocol


class CacheResource(StrEnum):
    ACTION_REQUEST_SCHEMA = "action-request-schema"
    ATTRIBUTE_SCHEMA = "attribute-schema"
    COLLECTION = "collection"
    COLLECTION_CONTINUATION = "collection-continuation"
    COLLECTION_LIST = "collection-list"
    COLLECTION_SEARCH = "collection-search"
    FILTER_DEFINITIONS = "filter-definitions"
    OFFERING = "offering"
    OFFERING_CONTINUATION = "offering-continuation"
    OFFERING_LIST = "offering-list"
    OFFERING_SEARCH = "offering-search"
    OPENAPI_DOCUMENT = "openapi-document"
    SERVICE_DOCUMENT = "service-document"
    SORT_DEFINITIONS = "sort-definitions"


@dataclass(frozen=True, slots=True)
class CacheScope:
    """An anonymous request or an isolated access context with an opaque partition."""

    partition: str | None = None


@dataclass(frozen=True, slots=True)
class CacheRequest:
    """Typed context and SDK-generated lookup key for one representation."""

    key: str
    resource: CacheResource
    scope: CacheScope


@dataclass(frozen=True, slots=True)
class CacheRecord:
    body: bytes
    etag: str | None
    expires: datetime
    final_url: str
    last_modified: str | None
    status: int
    stored: datetime
    final_method: str | None = None
    redirect_expires: datetime | None = None


class Cache(Protocol):
    """A synchronous, non-blocking adapter. Keys are opaque and may change."""

    def delete(self, key: str) -> None: ...

    def get(self, key: str) -> CacheRecord | None: ...

    def set(self, key: str, record: CacheRecord) -> None: ...


class AsyncCache(Protocol):
    """An async adapter; freshness and revalidation are handled by the SDK."""

    async def delete(self, request: CacheRequest) -> None: ...

    async def get(self, request: CacheRequest) -> CacheRecord | None: ...

    async def set(self, request: CacheRequest, record: CacheRecord) -> None: ...


class _CacheAccess:
    def __init__(self, cache: Cache | None, async_cache: AsyncCache | None) -> None:
        if cache is not None and async_cache is not None:
            raise ValueError("Provide cache or async_cache, not both")
        self._async_cache = async_cache
        self._cache = cache if cache is not None else MemoryCache()

    async def delete(self, request: CacheRequest) -> None:
        if self._async_cache is not None:
            await self._async_cache.delete(request)
        else:
            self._cache.delete(request.key)

    async def get(self, request: CacheRequest) -> CacheRecord | None:
        if self._async_cache is not None:
            return await self._async_cache.get(request)
        return self._cache.get(request.key)

    async def set(self, request: CacheRequest, record: CacheRecord) -> None:
        if self._async_cache is not None:
            await self._async_cache.set(request, record)
        else:
            self._cache.set(request.key, record)


def _cache_scope(kind: str, label: str) -> CacheScope:
    return CacheScope(_cache_digest((kind, label)))


def _cache_digest(parts: tuple[object, ...]) -> str:
    return hashlib.sha256(json.dumps(parts, separators=(",", ":")).encode()).hexdigest()


class MemoryCache:
    def __init__(self) -> None:
        self._records: dict[str, CacheRecord] = {}

    def delete(self, key: str) -> None:
        self._records.pop(key, None)

    def get(self, key: str) -> CacheRecord | None:
        return self._records.get(key)

    def set(self, key: str, record: CacheRecord) -> None:
        self._records[key] = record


@dataclass(frozen=True, slots=True)
class CacheFallbacks:
    collection: timedelta = timedelta(hours=1)
    offering: timedelta = timedelta(minutes=5)
    service_document: timedelta = timedelta(hours=4)
    search: timedelta = timedelta()
    filters: timedelta = timedelta(hours=1)
    sorts: timedelta = timedelta(hours=1)
    attribute_schema: timedelta = timedelta(hours=24)


def utc_now() -> datetime:
    return datetime.now(UTC)
