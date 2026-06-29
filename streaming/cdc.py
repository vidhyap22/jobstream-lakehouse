"""
streaming/cdc.py

Change Data Capture (CDC) detector.

On each scrape run, for every job posting we already have in the DB,
we compare the new scraped version against the stored version and emit
a `JobChange` event to the `job.changes` Kafka topic for any field that differs.

Fields monitored for changes:
  - salary_raw     (most valuable signal — companies adjust ranges)
  - location       (remote → hybrid, city changes)
  - remote         (remote policy changes)
  - title          (leveling changes, e.g. "Engineer" → "Senior Engineer")
  - url            (posting replaced with a new one)

Why CDC matters for the portfolio:
  - Demonstrates you understand data as a *stream of changes*, not just snapshots
  - Enables time-travel queries ("what was the salary 3 weeks ago?")
  - Powers the SCD2 snapshot in dbt
  - Real pattern used in production DE stacks (Debezium, Airbyte, Fivetran)

Run standalone:
    python -m streaming.cdc
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from typing import AsyncIterator

import asyncpg

from ingestion.schemas.job_posting import JobPosting

logger = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────
POSTGRES_DSN    = os.getenv("POSTGRES_DSN", "postgresql://jobtracker:jobtracker@localhost:5432/jobtracker")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_CHANGES   = "job.changes"

# Fields we monitor for CDC — order matters (more important fields first)
MONITORED_FIELDS = ["salary_raw", "location", "remote", "title", "url"]


# ── DB helpers ─────────────────────────────────────────────────────────────

FETCH_EXISTING_SQL = """
SELECT fingerprint, title, location, remote, url, salary_raw
FROM raw_job_postings
WHERE fingerprint = ANY($1::text[])
"""

INSERT_CHANGE_SQL = """
INSERT INTO job_change_log (fingerprint, field_changed, old_value, new_value, detected_at)
VALUES ($1, $2, $3, $4, $5)
"""


async def fetch_existing(
    pool: asyncpg.Pool,
    fingerprints: list[str],
) -> dict[str, dict]:
    """Fetch current DB state for a batch of fingerprints."""
    if not fingerprints:
        return {}
    async with pool.acquire() as conn:
        rows = await conn.fetch(FETCH_EXISTING_SQL, fingerprints)
    return {r["fingerprint"]: dict(r) for r in rows}


async def persist_changes(pool: asyncpg.Pool, changes: list[dict]) -> None:
    """Write detected changes to the job_change_log table."""
    if not changes:
        return
    async with pool.acquire() as conn:
        await conn.executemany(
            INSERT_CHANGE_SQL,
            [
                (
                    c["fingerprint"],
                    c["field_changed"],
                    c["old_value"],
                    c["new_value"],
                    c["detected_at"],
                )
                for c in changes
            ],
        )


# ── Change detection ──────────────────────────────────────────────────────

def detect_changes(
    existing: dict,
    new_posting: JobPosting,
) -> list[dict]:
    """
    Compare a new posting against the stored version.
    Returns a list of change dicts (one per changed field).
    """
    changes = []
    detected_at = datetime.now(timezone.utc)

    for field in MONITORED_FIELDS:
        old_val = existing.get(field)
        new_val = getattr(new_posting, field, None)

        # Normalize for comparison
        old_str = str(old_val).strip() if old_val is not None else None
        new_str = str(new_val).strip() if new_val is not None else None

        if old_str != new_str:
            changes.append({
                "fingerprint":   new_posting.fingerprint,
                "company":       new_posting.company,
                "title":         new_posting.title,
                "field_changed": field,
                "old_value":     old_str,
                "new_value":     new_str,
                "detected_at":   detected_at,
                "source":        new_posting.source.value,
            })
            logger.info(
                "CDC [%s] %s @ %s: %s changed %r → %r",
                new_posting.source.value,
                new_posting.title,
                new_posting.company,
                field,
                old_str,
                new_str,
            )

    return changes


# ── Kafka publishing ──────────────────────────────────────────────────────

def change_to_kafka_payload(change: dict) -> bytes:
    """Serialize a change event to JSON bytes for Kafka."""
    payload = {
        **change,
        "detected_at": change["detected_at"].isoformat(),
    }
    return json.dumps(payload).encode()


# ── Main CDC runner ───────────────────────────────────────────────────────

async def run_cdc(postings: list[JobPosting]) -> dict:
    """
    Given a list of freshly scraped postings, detect changes vs stored state
    and publish change events to Kafka.

    Returns stats dict: {total, changed, change_events}
    """
    if not postings:
        return {"total": 0, "changed": 0, "change_events": 0}

    pool = await asyncpg.create_pool(POSTGRES_DSN)
    from aiokafka import AIOKafkaProducer
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await producer.start()

    total_changes = 0
    postings_with_changes = 0

    try:
        # Batch lookup: fetch all existing records in one query
        fingerprints = [p.fingerprint for p in postings]
        existing = await fetch_existing(pool, fingerprints)

        # Only check postings we've seen before (new ones have no existing record)
        known_postings = [p for p in postings if p.fingerprint in existing]
        logger.info(
            "CDC: checking %d known postings (of %d total) for changes",
            len(known_postings), len(postings),
        )

        all_changes: list[dict] = []
        for posting in known_postings:
            changes = detect_changes(existing[posting.fingerprint], posting)
            if changes:
                postings_with_changes += 1
                total_changes += len(changes)
                all_changes.extend(changes)

        # Persist to DB log
        await persist_changes(pool, all_changes)

        # Publish to Kafka
        for change in all_changes:
            await producer.send_and_wait(
                TOPIC_CHANGES,
                value=change_to_kafka_payload(change),
                key=change["fingerprint"].encode(),
            )

        logger.info(
            "CDC complete: %d postings checked, %d with changes, %d change events",
            len(known_postings), postings_with_changes, total_changes,
        )

    finally:
        await producer.stop()
        await pool.close()

    return {
        "total":         len(postings),
        "changed":       postings_with_changes,
        "change_events": total_changes,
    }
