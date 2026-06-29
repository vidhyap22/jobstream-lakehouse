"""
ingestion/schemas/job_posting.py

Canonical normalized schema for a job posting.
All scrapers must produce a JobPosting — no raw dicts passed downstream.
"""

from __future__ import annotations

import hashlib
import re
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field, field_validator, model_validator


class JobSource(str, Enum):
    GREENHOUSE = "greenhouse"
    LEVER = "lever"
    GITHUB_JOBS = "github_jobs"
    WORKDAY = "workday"
    REMOTIVE = "remotive"


class JobPosting(BaseModel):
    # ── Identity ───────────────────────────────────────────────────────
    source: JobSource
    company: str
    title: str
    url: str

    # ── Location ───────────────────────────────────────────────────────
    location: str | None = None
    remote: bool = False

    # ── Content ────────────────────────────────────────────────────────
    description: str | None = None
    salary_raw: str | None = None          # unparsed, e.g. "$120k–$160k"

    # ── Timestamps ────────────────────────────────────────────────────
    posted_at: datetime | None = None
    scraped_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    # ── Raw payload (source-specific, for debugging) ──────────────────
    raw_payload: dict[str, Any] = Field(default_factory=dict)

    # ── Computed ──────────────────────────────────────────────────────
    fingerprint: str = Field(default="", description="Dedup hash, set by model_validator")

    # ------------------------------------------------------------------
    # Validators
    # ------------------------------------------------------------------

    @field_validator("company", "title", mode="before")
    @classmethod
    def strip_whitespace(cls, v: str) -> str:
        return v.strip() if v else v

    @field_validator("url", mode="before")
    @classmethod
    def clean_url(cls, v: str) -> str:
        # Strip tracking params that vary per-request (utm_*, gh_jid noise, etc.)
        v = v.strip()
        v = re.sub(r"\?.*$", "", v)   # drop all query params for fingerprinting
        return v

    @field_validator("location", mode="before")
    @classmethod
    def normalize_location(cls, v: str | None) -> str | None:
        if not v:
            return None
        v = v.strip()
        return v if v.lower() not in ("", "n/a", "none", "null") else None

    @model_validator(mode="after")
    def compute_fingerprint(self) -> "JobPosting":
        """
        Fingerprint is a stable hash of (company, title, location, source).
        Intentionally excludes URL and description so minor edits don't
        create duplicates, and excludes salary so CDC can detect changes.
        """
        raw = "|".join([
            self.company.lower().strip(),
            self.title.lower().strip(),
            (self.location or "").lower().strip(),
            self.source.value,
        ])
        self.fingerprint = hashlib.sha256(raw.encode()).hexdigest()[:16]
        return self

    @model_validator(mode="after")
    def infer_remote(self) -> "JobPosting":
        """Auto-detect remote from location/title if not already set."""
        if self.remote:
            return self
        location_lower = (self.location or "").lower()
        title_lower = self.title.lower()
        if any(word in location_lower or word in title_lower
               for word in ("remote", "anywhere", "work from home", "wfh")):
            self.remote = True
        return self

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def to_db_row(self) -> dict[str, Any]:
        """Return a dict ready to INSERT into raw_job_postings."""
        return {
            "fingerprint": self.fingerprint,
            "source": self.source.value,
            "company": self.company,
            "title": self.title,
            "location": self.location,
            "remote": self.remote,
            "url": self.url,
            "description": self.description,
            "salary_raw": self.salary_raw,
            "posted_at": self.posted_at,
            "scraped_at": self.scraped_at,
            "raw_payload": self.raw_payload,
        }

    def to_kafka_payload(self) -> dict[str, Any]:
        """Serializable dict for the Kafka producer."""
        d = self.model_dump(mode="json")
        # Convert enums to strings for JSON serialization
        d["source"] = self.source.value
        return d
