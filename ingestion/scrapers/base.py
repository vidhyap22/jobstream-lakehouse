"""
ingestion/scrapers/base.py

Abstract base class for all job scrapers.
Handles: shared httpx session, retry logic, rate limiting, run logging.
"""

from __future__ import annotations

import asyncio
import logging
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import AsyncIterator

import httpx

from ingestion.schemas.job_posting import JobPosting, JobSource

logger = logging.getLogger(__name__)


class BaseScraper(ABC):
    """
    Subclass this and implement `scrape()`.

    Each scraper is responsible for one source (Greenhouse, Lever, etc.)
    and yields JobPosting objects. The producer calls all scrapers
    concurrently via asyncio.gather.
    """

    source: JobSource          # must be set by subclass
    CONCURRENCY: int = 5       # max simultaneous requests per scraper
    REQUEST_TIMEOUT: float = 15.0
    RETRY_ATTEMPTS: int = 3
    RETRY_BACKOFF: float = 2.0  # seconds, doubles on each retry

    def __init__(self) -> None:
        self._sem = asyncio.Semaphore(self.CONCURRENCY)
        self._client: httpx.AsyncClient | None = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def __aenter__(self) -> "BaseScraper":
        self._client = httpx.AsyncClient(
            timeout=self.REQUEST_TIMEOUT,
            headers={"User-Agent": "JobTracker/1.0 (research scraper)"},
            follow_redirects=True,
        )
        return self

    async def __aexit__(self, *_: object) -> None:
        if self._client:
            await self._client.aclose()

    # ------------------------------------------------------------------
    # Abstract interface
    # ------------------------------------------------------------------

    @abstractmethod
    async def scrape(self) -> AsyncIterator[JobPosting]:
        """Yield normalized JobPosting objects."""
        ...

    # ------------------------------------------------------------------
    # Helpers available to subclasses
    # ------------------------------------------------------------------

    async def get(self, url: str, **kwargs: object) -> httpx.Response:
        """Rate-limited GET with automatic retry + exponential backoff."""
        async with self._sem:
            for attempt in range(self.RETRY_ATTEMPTS):
                try:
                    assert self._client is not None, "Client not initialized — use async with"
                    response = await self._client.get(url, **kwargs)
                    response.raise_for_status()
                    return response
                except (httpx.HTTPStatusError, httpx.RequestError) as exc:
                    if attempt == self.RETRY_ATTEMPTS - 1:
                        logger.error(
                            "Request failed after %d attempts: %s — %s",
                            self.RETRY_ATTEMPTS, url, exc,
                        )
                        raise
                    wait = self.RETRY_BACKOFF * (2 ** attempt)
                    logger.warning("Attempt %d failed for %s, retrying in %.1fs", attempt + 1, url, wait)
                    await asyncio.sleep(wait)
        raise RuntimeError("Unreachable")  # satisfies type checker

    @staticmethod
    def now_utc() -> datetime:
        return datetime.now(timezone.utc)
