"""
api/routes/search.py

POST /search — hybrid BM25 + pgvector semantic search with RRF fusion.
GET  /search/suggest — autocomplete on company + title.
"""

from __future__ import annotations

import os
from datetime import datetime
from typing import Annotated

import asyncpg
from fastapi import APIRouter, Request
from pydantic import BaseModel, Field

from api.auth import CurrentUser
from api.middleware.rate_limit import check_rate_limit, cache_get, cache_set, _cache_key
from api.search import hybrid_search

router = APIRouter(prefix="/search", tags=["search"])

POSTGRES_DSN = os.getenv("POSTGRES_DSN", "postgresql://jobtracker:jobtracker@localhost:5432/jobtracker")


# ── Request / response models ─────────────────────────────────────────────

class SearchFilters(BaseModel):
    remote:  bool | None = None
    company: str | None = None
    source:  str | None = None


class SearchRequest(BaseModel):
    query:   str         = Field(..., min_length=2, max_length=500, description="Natural language search query")
    limit:   int         = Field(default=20, ge=1, le=100)
    filters: SearchFilters = Field(default_factory=SearchFilters)


class SearchResult(BaseModel):
    fingerprint: str
    company:     str
    title:       str
    location:    str | None
    remote:      bool
    url:         str
    salary_raw:  str | None
    scraped_at:  datetime
    rrf_score:   float | None = None
    match_type:  str = "hybrid"   # hybrid | bm25_only | vector_only


class SearchResponse(BaseModel):
    query:    str
    results:  list[SearchResult]
    total:    int
    semantic: bool   # whether vector search was used


# ── Routes ────────────────────────────────────────────────────────────────

@router.post("", response_model=SearchResponse)
async def search(
    body: SearchRequest,
    request: Request,
    user: CurrentUser,
) -> SearchResponse:
    """
    Hybrid job search.

    Examples:
      - "backend engineer Python Kafka" → exact + semantic matches
      - "distributed systems infrastructure" → finds "Platform Engineer" via vectors
      - "remote data engineering Iceberg dbt" → multi-keyword with semantic expansion
    """
    await check_rate_limit(request, multiplier=5)

    cache_key = _cache_key(
        "search",
        query=body.query, limit=body.limit,
        remote=body.filters.remote, company=body.filters.company,
    )
    cached = await cache_get(cache_key)
    if cached:
        return SearchResponse(**cached)

    pool = await asyncpg.create_pool(POSTGRES_DSN)
    try:
        filters = body.filters.model_dump(exclude_none=True)
        raw_results = await hybrid_search(
            pool=pool,
            query=body.query,
            limit=body.limit,
            filters=filters or None,
        )
    finally:
        await pool.close()

    # Determine whether vector search was used
    used_semantic = any("rrf_score" in r for r in raw_results)

    results = [SearchResult(**r) for r in raw_results]
    response = SearchResponse(
        query=body.query,
        results=results,
        total=len(results),
        semantic=used_semantic,
    )
    await cache_set(cache_key, response.model_dump(), ttl=120)  # shorter TTL for search
    return response


@router.get("/suggest")
async def suggest(
    q: str,
    request: Request,
    user: CurrentUser,
    limit: int = 10,
) -> list[str]:
    """
    Autocomplete suggestions for company name + job title.
    Used by the frontend search bar.
    """
    await check_rate_limit(request, multiplier=5)
    if len(q) < 2:
        return []

    pool = await asyncpg.create_pool(POSTGRES_DSN)
    try:
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT DISTINCT title
                FROM raw_job_postings
                WHERE lower(title) LIKE lower($1)
                   OR lower(company) LIKE lower($1)
                ORDER BY title
                LIMIT $2
                """,
                f"%{q}%", limit,
            )
        return [r["title"] for r in rows]
    finally:
        await pool.close()
