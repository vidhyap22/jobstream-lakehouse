"""
ingestion/scrapers/greenhouse.py

Scrapes the Greenhouse public JSON API for a configured list of companies.
No auth required. Rate-limited and fully async.

API: GET https://boards-api.greenhouse.io/v1/boards/{company_slug}/jobs?content=true
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import AsyncIterator

from ingestion.scrapers.base import BaseScraper
from ingestion.schemas.job_posting import JobPosting, JobSource

logger = logging.getLogger(__name__)

# Pinned companies — always scraped regardless of discovery results.
GREENHOUSE_COMPANIES: list[str] = [
    "stripe",
    "anthropic",
]


class GreenhouseScraper(BaseScraper):
    source = JobSource.GREENHOUSE
    BASE_URL = "https://boards-api.greenhouse.io/v1/boards/{slug}/jobs"

    def __init__(self, extra_slugs: list[str] | None = None) -> None:
        super().__init__()
        # Merge pinned + dynamically discovered slugs, preserving order, deduped
        seen: set[str] = set()
        merged: list[str] = []
        for slug in GREENHOUSE_COMPANIES + (extra_slugs or []):
            if slug not in seen:
                seen.add(slug)
                merged.append(slug)
        self._slugs = merged
        logger.info("GreenhouseScraper: %d companies (%d pinned + %d discovered)",
                    len(self._slugs), len(GREENHOUSE_COMPANIES), len(extra_slugs or []))

    async def scrape(self) -> AsyncIterator[JobPosting]:
        for company_slug in self._slugs:
            url = self.BASE_URL.format(slug=company_slug)
            try:
                response = await self.get(url, params={"content": "true"})
                data = response.json()
            except Exception as exc:
                logger.warning("Greenhouse fetch failed for %s: %s", company_slug, exc)
                continue

            jobs = data.get("jobs", [])
            logger.info("Greenhouse %s: %d jobs", company_slug, len(jobs))

            for job in jobs:
                posting = self._parse(company_slug, job)
                if posting:
                    yield posting

    def _parse(self, company_slug: str, job: dict) -> JobPosting | None:
        try:
            # Location: Greenhouse returns a list of offices
            offices = job.get("offices", [])
            location = offices[0].get("name") if offices else None

            # Posted date
            posted_at = None
            if updated_at := job.get("updated_at"):
                try:
                    posted_at = datetime.fromisoformat(updated_at.replace("Z", "+00:00"))
                except (ValueError, AttributeError):
                    pass

            return JobPosting(
                source=self.source,
                company=job.get("company", {}).get("name") or company_slug.title(),
                title=job["title"],
                url=job["absolute_url"],
                location=location,
                description=job.get("content"),  # HTML, will be stripped later
                posted_at=posted_at,
                raw_payload={
                    "gh_id": job.get("id"),
                    "slug": company_slug,
                    "departments": [d.get("name") for d in job.get("departments", [])],
                },
            )
        except (KeyError, ValueError) as exc:
            logger.warning("Failed to parse Greenhouse job from %s: %s", company_slug, exc)
            return None
