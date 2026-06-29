"""
ingestion/scrapers/lever.py

Scrapes the Lever public JSON API for a configured list of companies.
No auth required.

API: GET https://api.lever.co/v0/postings/{company_slug}?mode=json
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import AsyncIterator

from ingestion.scrapers.base import BaseScraper
from ingestion.schemas.job_posting import JobPosting, JobSource

logger = logging.getLogger(__name__)

# Pinned companies — always scraped regardless of discovery results.
LEVER_COMPANIES: list[str] = []


class LeverScraper(BaseScraper):
    source = JobSource.LEVER
    BASE_URL = "https://api.lever.co/v0/postings/{slug}"

    def __init__(self, extra_slugs: list[str] | None = None) -> None:
        super().__init__()
        seen: set[str] = set()
        merged: list[str] = []
        for slug in LEVER_COMPANIES + (extra_slugs or []):
            if slug not in seen:
                seen.add(slug)
                merged.append(slug)
        self._slugs = merged
        logger.info("LeverScraper: %d companies (%d pinned + %d discovered)",
                    len(self._slugs), len(LEVER_COMPANIES), len(extra_slugs or []))

    async def scrape(self) -> AsyncIterator[JobPosting]:
        for company_slug in self._slugs:
            url = self.BASE_URL.format(slug=company_slug)
            try:
                response = await self.get(url, params={"mode": "json"})
                jobs = response.json()
            except Exception as exc:
                logger.warning("Lever fetch failed for %s: %s", company_slug, exc)
                continue

            logger.info("Lever %s: %d jobs", company_slug, len(jobs))

            for job in jobs:
                posting = self._parse(company_slug, job)
                if posting:
                    yield posting

    def _parse(self, company_slug: str, job: dict) -> JobPosting | None:
        try:
            # Lever categories contain location, team, commitment, etc.
            categories = job.get("categories", {})
            location = categories.get("location") or categories.get("allLocations", [None])[0]

            # Lever timestamps are Unix ms
            created_ms = job.get("createdAt")
            posted_at = None
            if created_ms:
                posted_at = datetime.fromtimestamp(created_ms / 1000, tz=timezone.utc)

            # Salary: sometimes in job.salaryRange
            salary_raw = None
            if sr := job.get("salaryRange"):
                min_s = sr.get("min", "")
                max_s = sr.get("max", "")
                currency = sr.get("currency", "USD")
                if min_s or max_s:
                    salary_raw = f"{currency} {min_s}–{max_s}".strip()

            # Description: Lever returns plain HTML in job.descriptionPlain or .description
            description = job.get("descriptionPlain") or job.get("description")

            return JobPosting(
                source=self.source,
                company=job.get("company") or company_slug.title(),
                title=job["text"],
                url=job["hostedUrl"],
                location=location,
                description=description,
                salary_raw=salary_raw,
                posted_at=posted_at,
                raw_payload={
                    "lever_id": job.get("id"),
                    "slug": company_slug,
                    "team": categories.get("team"),
                    "commitment": categories.get("commitment"),
                },
            )
        except (KeyError, ValueError) as exc:
            logger.warning("Failed to parse Lever job from %s: %s", company_slug, exc)
            return None
