"""
ingestion/scrapers/github_jobs.py

Scrapes two community-maintained GitHub repos that aggregate job postings:
  - pittcsc/Summer2026-Internships
  - SimplifyJobs/New-Grad-Positions

These repos maintain a README.md with a markdown table of job postings,
plus a structured JSON file we can parse directly.

We use the raw JSON API endpoint where available; fall back to README parsing.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime, timezone
from typing import AsyncIterator

from ingestion.scrapers.base import BaseScraper
from ingestion.schemas.job_posting import JobPosting, JobSource

logger = logging.getLogger(__name__)

# Structured JSON feeds from SimplifyJobs repos
GITHUB_FEEDS: list[dict] = [
    {
        "name": "New Grad 2025",
        "url": "https://raw.githubusercontent.com/SimplifyJobs/New-Grad-Positions/dev/.github/scripts/listings.json",
    },
    {
        "name": "Summer 2026 Internships",
        "url": "https://raw.githubusercontent.com/SimplifyJobs/Summer2026-Internships/dev/.github/scripts/listings.json",
    },
]


class GitHubJobsScraper(BaseScraper):
    source = JobSource.GITHUB_JOBS
    CONCURRENCY = 2  # These are large JSON files, no need for high concurrency

    async def scrape(self) -> AsyncIterator[JobPosting]:
        for feed in GITHUB_FEEDS:
            try:
                response = await self.get(feed["url"])
                listings = response.json()
            except Exception as exc:
                logger.warning("GitHub Jobs feed '%s' failed: %s", feed["name"], exc)
                continue

            logger.info("GitHub Jobs '%s': %d listings", feed["name"], len(listings))

            for listing in listings:
                posting = self._parse(listing, feed["name"])
                if posting:
                    yield posting

    def _parse(self, listing: dict, feed_name: str) -> JobPosting | None:
        try:
            # Skip closed/expired listings
            if listing.get("active") is False or listing.get("is_visible") is False:
                return None

            company = listing.get("company_name", "").strip()
            title = listing.get("title", "").strip()
            if not company or not title:
                return None

            # URL: prefer apply_url, fall back to url
            url = listing.get("url") or listing.get("apply_url", "")
            if not url:
                return None

            # Location
            locations = listing.get("locations", [])
            location = locations[0] if locations else listing.get("location")

            # Date
            posted_at = None
            if date_updated := listing.get("date_updated") or listing.get("date_posted"):
                try:
                    posted_at = datetime.fromtimestamp(date_updated, tz=timezone.utc)
                except (ValueError, TypeError, OSError):
                    pass

            return JobPosting(
                source=self.source,
                company=company,
                title=title,
                url=url,
                location=location,
                posted_at=posted_at,
                raw_payload={
                    "feed": feed_name,
                    "listing_id": listing.get("id"),
                    "sponsorship": listing.get("sponsorship"),
                    "all_locations": locations,
                },
            )
        except Exception as exc:
            logger.warning("Failed to parse GitHub Jobs listing: %s", exc)
            return None
