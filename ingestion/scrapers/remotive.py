"""
ingestion/scrapers/remotive.py

Scrapes the Remotive public API — no auth, no fixed company list required.
Remotive aggregates remote job postings and supports filtering by category,
which maps naturally onto our role_category system.

API: GET https://remotive.com/api/remote-jobs?category={category}&limit=200

Remotive category → our role_category:
  software-dev    → backend / fullstack / frontend
  data            → data
  devops-sysadmin → devops
  machine-learning → ml
  (all others skipped)

We still run extract_features() on each result so role_category / seniority /
tech_stack are populated consistently with the rest of the pipeline.

Environment variables:
    TARGET_ROLE_CATEGORIES  comma-separated (default: data,ml,backend)
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from typing import AsyncIterator

from ingestion.scrapers.base import BaseScraper
from ingestion.schemas.job_posting import JobPosting, JobSource
from ingestion.features import extract_features

logger = logging.getLogger(__name__)

# Maps our role_category values to Remotive API category slugs
ROLE_TO_REMOTIVE: dict[str, str] = {
    "data":     "data",
    "ml":       "machine-learning",
    "backend":  "software-dev",
    "frontend": "software-dev",
    "fullstack":"software-dev",
    "devops":   "devops-sysadmin",
    "security": "software-dev",
    "mobile":   "software-dev",
}


def _target_remotive_categories() -> list[str]:
    """Resolve unique Remotive category slugs for configured role categories."""
    raw = os.getenv("TARGET_ROLE_CATEGORIES", "data,ml,backend")
    roles = [r.strip() for r in raw.split(",") if r.strip()]
    seen: set[str] = set()
    result: list[str] = []
    for role in roles:
        cat = ROLE_TO_REMOTIVE.get(role)
        if cat and cat not in seen:
            result.append(cat)
            seen.add(cat)
    return result or ["software-dev", "data"]


class RemotiveScraper(BaseScraper):
    source = JobSource.REMOTIVE
    BASE_URL = "https://remotive.com/api/remote-jobs"
    CONCURRENCY = 3   # small number of category calls

    async def scrape(self) -> AsyncIterator[JobPosting]:
        target_roles_str = os.getenv("TARGET_ROLE_CATEGORIES", "data,ml,backend")
        target_roles = {r.strip() for r in target_roles_str.split(",") if r.strip()}
        remotive_cats = _target_remotive_categories()

        seen_ids: set[int] = set()  # de-dupe across category calls

        for category in remotive_cats:
            try:
                resp = await self.get(self.BASE_URL, params={"category": category, "limit": 200})
                jobs = resp.json().get("jobs", [])
            except Exception as exc:
                logger.warning("Remotive fetch failed for category=%s: %s", category, exc)
                continue

            logger.info("Remotive category=%s: %d jobs", category, len(jobs))

            for job in jobs:
                job_id = job.get("id")
                if job_id in seen_ids:
                    continue
                seen_ids.add(job_id)

                posting = self._parse(job, target_roles)
                if posting:
                    yield posting

    def _parse(self, job: dict, target_roles: set[str]) -> JobPosting | None:
        try:
            title   = job.get("job_type", "")   # "full_time" etc — not the title
            title   = job.get("title", "").strip()
            company = job.get("company_name", "").strip()
            url     = job.get("url", "").strip()

            if not (title and company and url):
                return None

            # Filter by role category using the same features pipeline
            description = job.get("description", "")
            features = extract_features(title, description[:1000])
            if features.role_category not in target_roles:
                return None

            # Location / remote
            candidate_required = job.get("candidate_required_location", "") or ""
            is_remote = True  # Remotive is remote-only

            # Posted date
            posted_at = None
            if pub_date := job.get("publication_date"):
                try:
                    posted_at = datetime.fromisoformat(pub_date.replace("Z", "+00:00"))
                except (ValueError, AttributeError):
                    pass

            # Salary
            salary_raw = job.get("salary") or None

            return JobPosting(
                source=self.source,
                company=company,
                title=title,
                url=url,
                location=candidate_required or "Remote",
                remote=is_remote,
                description=description,
                salary_raw=salary_raw,
                posted_at=posted_at,
                raw_payload={
                    "remotive_id":  job.get("id"),
                    "category":     job.get("category"),
                    "job_type":     job.get("job_type"),
                    "company_logo": job.get("company_logo"),
                    "tags":         job.get("tags", []),
                },
            )
        except Exception as exc:
            logger.warning("Failed to parse Remotive job: %s", exc)
            return None
