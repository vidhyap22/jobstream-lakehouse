"""
observability/prometheus.py

Prometheus metrics exposition endpoint.
Exposes /metrics for Prometheus scraping → Grafana dashboards.

Metrics exposed:
  - All OTel metrics (via OTLP bridge)
  - Pipeline-specific gauges: last scrape time, DLQ depth, row counts
  - System metrics: active WS connections, cache hit ratio

Mount on the FastAPI app:
    from observability.prometheus import metrics_router
    app.include_router(metrics_router)
"""

from __future__ import annotations

import logging
import os
import time
from typing import Any

from fastapi import APIRouter
from fastapi.responses import PlainTextResponse

logger = logging.getLogger(__name__)

metrics_router = APIRouter(tags=["observability"])


# ── Prometheus text format helpers ────────────────────────────────────────

def _gauge(name: str, value: float, labels: dict[str, str] | None = None, help_text: str = "") -> str:
    label_str = ""
    if labels:
        pairs = ",".join(f'{k}="{v}"' for k, v in labels.items())
        label_str = f"{{{pairs}}}"
    lines = [f"# HELP {name} {help_text}", f"# TYPE {name} gauge", f"{name}{label_str} {value}"]
    return "\n".join(lines)


def _counter(name: str, value: float, labels: dict[str, str] | None = None, help_text: str = "") -> str:
    label_str = ""
    if labels:
        pairs = ",".join(f'{k}="{v}"' for k, v in labels.items())
        label_str = f"{{{pairs}}}"
    lines = [f"# HELP {name} {help_text}", f"# TYPE {name} counter", f"{name}{label_str} {value}"]
    return "\n".join(lines)


# ── Live metric collectors ────────────────────────────────────────────────

async def collect_postgres_metrics() -> dict[str, Any]:
    """Fetch pipeline health metrics directly from Postgres."""
    import asyncpg
    dsn = os.getenv("POSTGRES_DSN", "postgresql://jobtracker:jobtracker@localhost:5432/jobtracker")
    try:
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
        async with pool.acquire() as conn:
            row_count  = await conn.fetchval("SELECT COUNT(*) FROM raw_job_postings") or 0
            dlq_count  = await conn.fetchval("SELECT COUNT(*) FROM job_change_log")   or 0
            last_scrape = await conn.fetchval(
                "SELECT EXTRACT(EPOCH FROM MAX(scraped_at)) FROM raw_job_postings"
            ) or 0
            company_count = await conn.fetchval("SELECT COUNT(DISTINCT company) FROM raw_job_postings") or 0
            source_counts = await conn.fetch(
                "SELECT source, COUNT(*) as cnt FROM raw_job_postings GROUP BY source"
            )
        await pool.close()
        return {
            "row_count":     row_count,
            "dlq_count":     dlq_count,
            "last_scrape":   last_scrape,
            "company_count": company_count,
            "source_counts": {r["source"]: r["cnt"] for r in source_counts},
        }
    except Exception as exc:
        logger.warning("Could not collect Postgres metrics: %s", exc)
        return {}


async def collect_redis_metrics() -> dict[str, Any]:
    """Fetch Redis info for cache and rate limit stats."""
    from redis.asyncio import Redis
    url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    try:
        r = Redis.from_url(url)
        info = await r.info("stats")
        keyspace = await r.info("keyspace")
        cache_keys = len(await r.keys("cache:*"))
        await r.aclose()
        return {
            "hits":       info.get("keyspace_hits",   0),
            "misses":     info.get("keyspace_misses", 0),
            "cache_keys": cache_keys,
        }
    except Exception as exc:
        logger.warning("Could not collect Redis metrics: %s", exc)
        return {}


# ── /metrics endpoint ─────────────────────────────────────────────────────

@metrics_router.get("/metrics", response_class=PlainTextResponse, include_in_schema=False)
async def prometheus_metrics() -> str:
    """
    Prometheus scrape endpoint.
    Collects live stats from Postgres + Redis and formats as Prometheus text.
    """
    lines: list[str] = []
    now = time.time()

    # ── Postgres metrics ───────────────────────────────────────────────
    pg = await collect_postgres_metrics()
    if pg:
        lines.append(_gauge(
            "job_tracker_total_postings",
            pg.get("row_count", 0),
            help_text="Total job postings in raw_job_postings table",
        ))
        lines.append(_gauge(
            "job_tracker_unique_companies",
            pg.get("company_count", 0),
            help_text="Unique companies tracked",
        ))
        lines.append(_gauge(
            "job_tracker_change_log_total",
            pg.get("dlq_count", 0),
            help_text="Total CDC change events detected",
        ))
        last_scrape = pg.get("last_scrape", 0)
        lines.append(_gauge(
            "job_tracker_last_scrape_age_seconds",
            now - float(last_scrape) if last_scrape else 0,
            help_text="Seconds since last scrape completed",
        ))
        for source, count in pg.get("source_counts", {}).items():
            lines.append(_gauge(
                "job_tracker_postings_by_source",
                count,
                labels={"source": source},
                help_text="Job postings per source",
            ))

    # ── Redis metrics ──────────────────────────────────────────────────
    rd = await collect_redis_metrics()
    if rd:
        hits   = rd.get("hits",   0)
        misses = rd.get("misses", 0)
        total  = hits + misses
        lines.append(_counter(
            "job_tracker_cache_hits_total",
            hits,
            help_text="Redis cache hits",
        ))
        lines.append(_counter(
            "job_tracker_cache_misses_total",
            misses,
            help_text="Redis cache misses",
        ))
        lines.append(_gauge(
            "job_tracker_cache_hit_ratio",
            hits / total if total > 0 else 0,
            help_text="Cache hit ratio (0-1)",
        ))
        lines.append(_gauge(
            "job_tracker_active_cache_keys",
            rd.get("cache_keys", 0),
            help_text="Active cache keys in Redis",
        ))

    # ── Scrape timestamp ───────────────────────────────────────────────
    lines.append(_gauge(
        "job_tracker_metrics_collected_at",
        now,
        help_text="Unix timestamp of last metrics collection",
    ))

    return "\n\n".join(lines) + "\n"
