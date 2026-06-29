"""
api/routes/jobs.py

Job posting endpoints. All reads go through DuckDB (fast OLAP).
Results cached in Redis for 5 minutes.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel

from api.auth import CurrentUser
from api.middleware.rate_limit import check_rate_limit, cache_get, cache_set, _cache_key

router = APIRouter(prefix="/jobs", tags=["jobs"])


# ── Response models ───────────────────────────────────────────────────────

class JobSummary(BaseModel):
    fingerprint: str
    source: str
    company: str
    title: str
    location: str | None
    remote: bool
    url: str
    salary_raw: str | None
    seniority_guess: str | None = None
    scraped_at: datetime


class JobDetail(JobSummary):
    description: str | None
    is_data_role: bool | None
    is_backend_role: bool | None
    is_ml_role: bool | None
    has_python: bool | None
    has_go: bool | None
    has_k8s: bool | None
    days_old: int | None


class PaginatedJobs(BaseModel):
    items: list[JobSummary]
    total: int
    page: int
    page_size: int
    has_next: bool


# ── DuckDB query ──────────────────────────────────────────────────────────

def _query_jobs(
    company: str | None,
    source: str | None,
    remote_only: bool,
    seniority: str | None,
    since_days: int,
    page: int,
    page_size: int,
) -> tuple[list[dict], int]:
    """Read from DuckDB mart. Returns (rows, total_count)."""
    import os
    from pathlib import Path
    import duckdb

    lake_base = Path(os.getenv("LAKE_BASE", "data/lake"))
    parquet_glob = str(lake_base / "job_postings" / "**" / "*.parquet")

    try:
        con = duckdb.connect()
        con.execute(f"""
            CREATE OR REPLACE VIEW job_postings AS
            SELECT *, ingested_date
            FROM read_parquet('{parquet_glob}', hive_partitioning=true)
        """)
    except Exception:
        # Lake not yet populated — return empty
        return [], 0

    filters = [f"ingested_date >= current_date - INTERVAL '{since_days} days'"]
    if company:
        filters.append(f"lower(company) LIKE lower('%{company}%')")
    if source:
        filters.append(f"source = '{source}'")
    if remote_only:
        filters.append("remote = true")
    if seniority:
        filters.append(f"seniority_guess = '{seniority}'")

    where = " AND ".join(filters)
    offset = (page - 1) * page_size

    total = con.execute(f"SELECT COUNT(*) FROM job_postings WHERE {where}").fetchone()[0]
    rows  = con.execute(f"""
        SELECT fingerprint, source, company, title, location, remote,
               url, salary_raw, scraped_at, seniority_guess
        FROM job_postings WHERE {where}
        ORDER BY scraped_at DESC
        LIMIT {page_size} OFFSET {offset}
    """).fetchdf().to_dict("records")

    return rows, total


# ── Routes ────────────────────────────────────────────────────────────────

@router.get("", response_model=PaginatedJobs)
async def list_jobs(
    request: Request,
    user: CurrentUser,
    company:     Annotated[str | None, Query(description="Filter by company name (partial match)")] = None,
    source:      Annotated[str | None, Query(description="greenhouse | lever | github_jobs")] = None,
    remote_only: Annotated[bool,       Query(description="Remote positions only")] = False,
    seniority:   Annotated[str | None, Query(description="senior | mid | junior | intern | lead")] = None,
    since_days:  Annotated[int,        Query(ge=1, le=365)] = 30,
    page:        Annotated[int,        Query(ge=1)] = 1,
    page_size:   Annotated[int,        Query(ge=1, le=100)] = 25,
) -> PaginatedJobs:
    """
    List job postings with filters and pagination.
    Results cached 5 minutes per unique filter combination.
    Authenticated users get 5x rate limit.
    """
    await check_rate_limit(request, multiplier=5)

    cache_key = _cache_key(
        "jobs",
        company=company, source=source, remote_only=remote_only,
        seniority=seniority, since_days=since_days, page=page, page_size=page_size,
    )
    cached = await cache_get(cache_key)
    if cached:
        return PaginatedJobs(**cached)

    rows, total = _query_jobs(company, source, remote_only, seniority, since_days, page, page_size)
    result = PaginatedJobs(
        items=[JobSummary(**r) for r in rows],
        total=total,
        page=page,
        page_size=page_size,
        has_next=(page * page_size) < total,
    )
    await cache_set(cache_key, result.model_dump())
    return result


@router.get("/{fingerprint}", response_model=JobDetail)
async def get_job(fingerprint: str, request: Request, user: CurrentUser) -> JobDetail:
    """Get full detail for a single job posting by fingerprint."""
    await check_rate_limit(request, multiplier=5)
    import asyncpg, os
    pool = await asyncpg.create_pool(os.getenv("POSTGRES_DSN", "postgresql://jobtracker:jobtracker@localhost:5432/jobtracker"))
    try:
        row = await pool.fetchrow(
            "SELECT * FROM raw_job_postings WHERE fingerprint = $1", fingerprint
        )
        if not row:
            from fastapi import HTTPException
            raise HTTPException(status_code=404, detail="Job not found")
        return JobDetail(**dict(row))
    finally:
        await pool.close()
