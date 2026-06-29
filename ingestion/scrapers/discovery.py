"""
ingestion/scrapers/discovery.py

Dynamically discovers companies on Greenhouse and Lever that are actively
hiring for target role categories.

How it works:
  1. Probes a broad candidate list of known tech company slugs on each platform.
  2. Fetches each company's job board and runs extract_features() on every posting.
  3. If any job matches a target role category (or keyword), the company is kept.
  4. Results are cached in Redis for DISCOVERY_CACHE_TTL_SECS to avoid hammering
     APIs on every run.

Usage:
    from ingestion.scrapers.discovery import discover_companies

    found = await discover_companies(
        target_categories=["data", "ml", "backend"],
        keywords=["kafka", "dbt", "spark"],
        redis=redis_client,
    )
    # found == {"greenhouse": ["stripe", "clickhouse", ...], "lever": ["openai", ...]}

Environment variables:
    TARGET_ROLE_CATEGORIES  comma-separated role categories (default: data,ml,backend)
    DISCOVERY_CACHE_TTL     seconds to cache results (default: 86400 = 24 h)
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from typing import Any

import httpx
from redis.asyncio import Redis

from ingestion.features import extract_features

logger = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────
DISCOVERY_CACHE_TTL_SECS = int(os.getenv("DISCOVERY_CACHE_TTL", 60 * 60 * 24))  # 24 h
DISCOVERY_CONCURRENCY    = int(os.getenv("DISCOVERY_CONCURRENCY", "10"))
REQUEST_TIMEOUT          = 12.0

# ── Candidate slugs ───────────────────────────────────────────────────────
# These are probed each discovery run. Unknown slugs return 404 and are skipped.
# Add new companies here — the discovery filter handles whether they're relevant.

GREENHOUSE_CANDIDATES: list[str] = [
    # Core data / infra
    "anthropic", "stripe", "clickhouse", "databricks", "confluent",
    "fivetran", "airbyte", "segment", "hightouch", "census",
    "rudderstack", "cube-dev", "lightdash", "preset", "metabase",
    "grafana", "dbtlabs", "datafold", "montecarlo", "acceldata",
    "tecton", "feast", "hopsworks", "arize", "whylabs", "fiddler",
    "weights-biases", "comet", "neptune",
    # Databases / storage
    "elastic", "mongodb", "cockroachdb", "yugabyte", "singlestore",
    "pinecone", "weaviate", "qdrant", "chroma", "zilliz",
    "neon", "supabase", "planetscale", "turso",
    # Cloud / infra
    "cloudflare", "fastly", "hashicorp", "pulumi", "snyk", "semgrep",
    "lacework", "wiz", "orca-security", "aquasec",
    "datadog", "newrelic", "pagerduty",
    # Platforms / SaaS
    "figma", "notion", "linear", "vercel", "netlify", "render",
    "replit", "sourcegraph", "codeium", "tabnine",
    "twilio", "plaid", "carta", "lattice", "gusto", "zendesk",
    "mixpanel", "amplitude", "braze",
    # AI / ML
    "cohere", "modal", "together", "replicate", "scale",
    "huggingface", "starburst", "dremio", "imply", "rockset",
    # Consumer tech / fintech
    "airbnb", "lyft", "doordash", "coinbase", "robinhood", "chime",
    "github", "docker",
]

LEVER_CANDIDATES: list[str] = [
    # AI / ML
    "openai", "perplexity", "mistral", "adept", "inflection",
    "stability", "runway", "eleven-labs", "character",
    # Data / tooling
    "prefect", "dagster", "mage-ai", "elementary-data",
    "great-expectations", "dune", "flipside", "nansen", "messari",
    # Product / infra
    "retool", "hex", "modal", "replit",
    # Fintech / enterprise
    "brex", "ramp", "rippling", "anduril",
    "scale-ai", "cohere",
    # Observability / analytics
    "honeycomb", "lightstep", "chronosphere", "baselime",
]

# ── Platform probers ──────────────────────────────────────────────────────

async def _probe_greenhouse(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    slug: str,
    target_categories: set[str],
    keywords: set[str],
) -> str | None:
    """Return slug if the company has any job matching targets; else None."""
    url = f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs"
    async with sem:
        try:
            resp = await client.get(url, params={"content": "true"}, timeout=REQUEST_TIMEOUT)
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            jobs = resp.json().get("jobs", [])
        except Exception as exc:
            logger.debug("Greenhouse probe failed for %s: %s", slug, exc)
            return None

    for job in jobs:
        title = job.get("title", "")
        desc  = (job.get("content") or "")[:500]
        features = extract_features(title, desc)
        if features.role_category in target_categories:
            return slug
        if keywords and keywords.intersection(features.tech_stack):
            return slug
    return None


async def _probe_lever(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    slug: str,
    target_categories: set[str],
    keywords: set[str],
) -> str | None:
    """Return slug if the company has any job matching targets; else None."""
    url = f"https://api.lever.co/v0/postings/{slug}"
    async with sem:
        try:
            resp = await client.get(url, params={"mode": "json"}, timeout=REQUEST_TIMEOUT)
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            jobs = resp.json()
            if not isinstance(jobs, list):
                return None
        except Exception as exc:
            logger.debug("Lever probe failed for %s: %s", slug, exc)
            return None

    for job in jobs:
        title = job.get("text", "")
        desc  = (job.get("descriptionPlain") or "")[:500]
        features = extract_features(title, desc)
        if features.role_category in target_categories:
            return slug
        if keywords and keywords.intersection(features.tech_stack):
            return slug
    return None


# ── Cache helpers ─────────────────────────────────────────────────────────

_CACHE_KEY = "discovery:companies:v1"


async def _load_cache(redis: Redis) -> dict[str, list[str]] | None:
    raw = await redis.get(_CACHE_KEY)
    if raw:
        return json.loads(raw)
    return None


async def _save_cache(redis: Redis, result: dict[str, list[str]]) -> None:
    await redis.set(_CACHE_KEY, json.dumps(result), ex=DISCOVERY_CACHE_TTL_SECS)


# ── Public API ────────────────────────────────────────────────────────────

async def discover_companies(
    target_categories: list[str] | None = None,
    keywords: list[str] | None = None,
    redis: Redis | None = None,
    skip_cache: bool = False,
) -> dict[str, list[str]]:
    """
    Probe candidate company lists and return those with matching jobs.

    Args:
        target_categories: role categories to match (default: from TARGET_ROLE_CATEGORIES env)
        keywords:          tech stack keywords to also match (e.g. ["kafka", "dbt"])
        redis:             if provided, results are cached for DISCOVERY_CACHE_TTL_SECS
        skip_cache:        force re-probe even if cache is warm

    Returns:
        {"greenhouse": [<slug>, ...], "lever": [<slug>, ...]}
    """
    if target_categories is None:
        raw_cats = os.getenv("TARGET_ROLE_CATEGORIES", "data,ml,backend")
        target_categories = [c.strip() for c in raw_cats.split(",") if c.strip()]

    cats_set = set(target_categories)
    kw_set   = set(k.lower() for k in (keywords or []))

    # Try cache first
    if redis and not skip_cache:
        cached = await _load_cache(redis)
        if cached is not None:
            logger.info(
                "Discovery cache hit — greenhouse=%d, lever=%d",
                len(cached.get("greenhouse", [])),
                len(cached.get("lever", [])),
            )
            return cached

    logger.info(
        "Running company discovery — categories=%s, keywords=%s, "
        "candidates: greenhouse=%d, lever=%d",
        sorted(cats_set), sorted(kw_set),
        len(GREENHOUSE_CANDIDATES), len(LEVER_CANDIDATES),
    )

    sem = asyncio.Semaphore(DISCOVERY_CONCURRENCY)
    headers = {"User-Agent": "JobTracker/1.0 (research scraper)"}

    async with httpx.AsyncClient(headers=headers, follow_redirects=True) as client:
        gh_tasks = [
            _probe_greenhouse(client, sem, slug, cats_set, kw_set)
            for slug in GREENHOUSE_CANDIDATES
        ]
        lv_tasks = [
            _probe_lever(client, sem, slug, cats_set, kw_set)
            for slug in LEVER_CANDIDATES
        ]

        gh_results, lv_results = await asyncio.gather(
            asyncio.gather(*gh_tasks, return_exceptions=True),
            asyncio.gather(*lv_tasks, return_exceptions=True),
        )

    discovered_gh = [r for r in gh_results if isinstance(r, str)]
    discovered_lv = [r for r in lv_results if isinstance(r, str)]

    result = {"greenhouse": discovered_gh, "lever": discovered_lv}
    logger.info(
        "Discovery complete — found greenhouse=%d, lever=%d",
        len(discovered_gh), len(discovered_lv),
    )

    if redis:
        await _save_cache(redis, result)

    return result
