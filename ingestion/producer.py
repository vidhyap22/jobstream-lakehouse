"""
ingestion/producer.py

Runs all scrapers concurrently (asyncio.gather), deduplicates by fingerprint
using Redis, and publishes new postings to the Kafka `job.postings` topic.

Run:
    python -m ingestion.producer
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timezone

from aiokafka import AIOKafkaProducer
from redis.asyncio import Redis

from ingestion.scrapers.base import BaseScraper
from ingestion.scrapers.greenhouse import GreenhouseScraper
from ingestion.scrapers.lever import LeverScraper
from ingestion.scrapers.github_jobs import GitHubJobsScraper
from ingestion.scrapers.remotive import RemotiveScraper
from ingestion.scrapers.discovery import discover_companies
from ingestion.schemas.job_posting import JobPosting

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger(__name__)

# ── Config ─────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
REDIS_URL       = os.getenv("REDIS_URL", "redis://localhost:6379/0")
TOPIC_POSTINGS  = "job.postings"
DEDUP_TTL_SECS  = 60 * 60 * 24 * 7  # 7 days — re-emit if not seen in a week


# ── Deduplication ──────────────────────────────────────────────────────────

async def is_duplicate(redis: Redis, fingerprint: str) -> bool:
    """Return True if we've already published this fingerprint recently."""
    key = f"job:seen:{fingerprint}"
    result = await redis.set(key, "1", nx=True, ex=DEDUP_TTL_SECS)
    # SET NX returns None if key already existed (duplicate), True if new
    return result is None


# ── Scraper runner ─────────────────────────────────────────────────────────

async def run_scraper(
    scraper: BaseScraper,
    producer: AIOKafkaProducer,
    redis: Redis,
    stats: dict,
) -> None:
    """Run a single scraper, dedup, and publish to Kafka."""
    source = scraper.source.value
    found = new = errors = 0

    async with scraper:
        async for posting in scraper.scrape():
            found += 1
            try:
                if await is_duplicate(redis, posting.fingerprint):
                    continue

                payload = json.dumps(posting.to_kafka_payload()).encode()
                await producer.send_and_wait(
                    TOPIC_POSTINGS,
                    value=payload,
                    key=posting.fingerprint.encode(),
                )
                new += 1
                logger.debug("Published: [%s] %s @ %s", source, posting.title, posting.company)

            except Exception as exc:
                errors += 1
                logger.error("Failed to publish posting %s: %s", posting.fingerprint, exc)

    stats[source] = {"found": found, "new": new, "errors": errors}
    logger.info("✓ %s — found=%d  new=%d  errors=%d", source, found, new, errors)


# ── Main ───────────────────────────────────────────────────────────────────

async def main() -> None:
    started_at = datetime.now(timezone.utc)
    logger.info("Starting ingestion run at %s", started_at.isoformat())

    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    redis = Redis.from_url(REDIS_URL, decode_responses=True)

    # ── Discovery: find companies matching target role categories ──────────
    # Results are Redis-cached for 24 h, so this is cheap on repeat runs.
    logger.info("Running company discovery…")
    discovered = await discover_companies(redis=redis)
    logger.info(
        "Discovery: +%d Greenhouse, +%d Lever companies",
        len(discovered["greenhouse"]), len(discovered["lever"]),
    )

    scrapers: list[BaseScraper] = [
        GreenhouseScraper(extra_slugs=discovered["greenhouse"]),
        LeverScraper(extra_slugs=discovered["lever"]),
        GitHubJobsScraper(),
        RemotiveScraper(),
    ]

    await producer.start()
    try:
        stats: dict = {}
        await asyncio.gather(
            *[run_scraper(s, producer, redis, stats) for s in scrapers],
            return_exceptions=True,  # don't let one failure kill others
        )
    finally:
        await producer.stop()
        await redis.aclose()

    # Summary
    total_found = sum(v["found"] for v in stats.values())
    total_new   = sum(v["new"]   for v in stats.values())
    elapsed     = (datetime.now(timezone.utc) - started_at).total_seconds()
    logger.info(
        "Run complete in %.1fs — total found=%d  total new=%d",
        elapsed, total_found, total_new,
    )


if __name__ == "__main__":
    asyncio.run(main())
