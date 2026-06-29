"""
api/routes/companies.py

Company hiring signals endpoints.
Reads from dim_companies (dbt mart) and company_hiring_signals (Flink output).
"""

from __future__ import annotations

import os
from datetime import datetime
from typing import Annotated

import asyncpg
from fastapi import APIRouter, Query, Request
from pydantic import BaseModel

from api.auth import CurrentUser
from api.middleware.rate_limit import check_rate_limit, cache_get, cache_set, _cache_key

router = APIRouter(prefix="/companies", tags=["companies"])

POSTGRES_DSN = os.getenv("POSTGRES_DSN", "postgresql://jobtracker:jobtracker@localhost:5432/jobtracker")


class CompanySignal(BaseModel):
    company:             str
    total_open_roles:    int | None = None
    remote_roles:        int | None = None
    roles_last_7d:       int | None = None
    hiring_velocity:     float | None = None
    avg_salary_k:        float | None = None
    salary_changes:      int | None = None
    most_common_location: str | None = None
    computed_at:         datetime | None = None


@router.get("", response_model=list[CompanySignal])
async def list_companies(
    request: Request,
    user: CurrentUser,
    min_roles:  Annotated[int,  Query(ge=0)] = 1,
    limit:      Annotated[int,  Query(ge=1, le=200)] = 50,
    sort_by:    Annotated[str,  Query(description="total_open_roles | roles_last_7d | hiring_velocity")] = "total_open_roles",
) -> list[CompanySignal]:
    """
    List companies ranked by hiring activity.
    Merges dbt mart counts with Flink streaming signals.
    """
    await check_rate_limit(request, multiplier=5)

    cache_key = _cache_key("companies", min_roles=min_roles, limit=limit, sort_by=sort_by)
    cached = await cache_get(cache_key)
    if cached:
        return [CompanySignal(**c) for c in cached]

    pool = await asyncpg.create_pool(POSTGRES_DSN)
    try:
        async with pool.acquire() as conn:
            # Try dbt mart first (most complete)
            try:
                rows = await conn.fetch(
                    f"""
                    SELECT company, total_open_roles, remote_roles,
                           roles_last_7d, hiring_velocity_score AS hiring_velocity,
                           most_common_location
                    FROM marts.dim_companies
                    WHERE total_open_roles >= $1
                    ORDER BY {sort_by} DESC NULLS LAST
                    LIMIT $2
                    """,
                    min_roles, limit,
                )
            except Exception:
                # dbt mart not yet run — fall back to raw aggregation
                rows = await conn.fetch(
                    """
                    SELECT company,
                           COUNT(*) AS total_open_roles,
                           COUNT(*) FILTER (WHERE remote) AS remote_roles,
                           COUNT(*) FILTER (WHERE scraped_at >= NOW() - INTERVAL '7 days') AS roles_last_7d,
                           NULL::float AS hiring_velocity,
                           NULL::text AS most_common_location
                    FROM raw_job_postings
                    GROUP BY company
                    HAVING COUNT(*) >= $1
                    ORDER BY COUNT(*) DESC
                    LIMIT $2
                    """,
                    min_roles, limit,
                )

            # Enrich with Flink signals where available
            flink_rows = await conn.fetch(
                "SELECT company, avg_salary_k, salary_changes, computed_at FROM company_hiring_signals"
            )
            flink_map = {r["company"]: dict(r) for r in flink_rows}

            results = []
            for row in rows:
                d = dict(row)
                flink = flink_map.get(d["company"], {})
                results.append(CompanySignal(
                    **d,
                    avg_salary_k=flink.get("avg_salary_k"),
                    salary_changes=flink.get("salary_changes"),
                    computed_at=flink.get("computed_at"),
                ))

    finally:
        await pool.close()

    await cache_set(cache_key, [r.model_dump() for r in results], ttl=300)
    return results
