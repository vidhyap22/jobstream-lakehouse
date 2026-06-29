"""
ingestion/consumer.py

Consumes the `job.postings` Kafka topic and writes to Postgres raw_job_postings.
Uses asyncpg for async Postgres writes.

Run:
    python -m ingestion.consumer
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
from datetime import datetime, timezone

import asyncpg
from aiokafka import AIOKafkaConsumer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
POSTGRES_DSN    = os.getenv("POSTGRES_DSN", "postgresql://jobtracker:jobtracker@localhost:5432/jobtracker")
TOPIC_POSTINGS  = "job.postings"
CONSUMER_GROUP  = "job-tracker-consumer"

# Batch writes: collect up to BATCH_SIZE messages or wait BATCH_TIMEOUT_MS before flushing
BATCH_SIZE       = 50
BATCH_TIMEOUT_MS = 5_000   # 5 seconds


INSERT_SQL = """
INSERT INTO raw_job_postings
    (fingerprint, source, company, title, location, remote, url,
     description, salary_raw, posted_at, scraped_at, raw_payload)
VALUES
    ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
ON CONFLICT (fingerprint) DO NOTHING
"""


def _parse_dt(value):
    """Kafka payloads carry timestamps as ISO strings — convert to datetime for asyncpg."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    return datetime.fromisoformat(value)

async def write_batch(pool: asyncpg.Pool, batch: list[dict]) -> int:
    """Insert a batch of job postings. Returns count of rows actually inserted."""
    rows = [
        (
            r["fingerprint"],
            r["source"],
            r["company"],
            r["title"],
            r.get("location"),
            r.get("remote", False),
            r["url"],
            r.get("description"),
            r.get("salary_raw"),
            _parse_dt(r.get("posted_at")),
            _parse_dt(r.get("scraped_at")),
            json.dumps(r.get("raw_payload", {})),
        )
        for r in batch
    ]
    async with pool.acquire() as conn:
        result = await conn.executemany(INSERT_SQL, rows)
    try:
        inserted = int(str(result).split()[-1]) if result else 0
    except (IndexError, ValueError):
        inserted = len(batch)
    return inserted


async def consume(pool: asyncpg.Pool, stop_event: asyncio.Event) -> None:
    consumer = AIOKafkaConsumer(
        TOPIC_POSTINGS,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,   # manual commit after successful DB write
    )
    await consumer.start()
    logger.info("Consumer started, listening on %s", TOPIC_POSTINGS)

    batch: list[dict] = []
    total_written = 0

    try:
        while not stop_event.is_set():
            try:
                msg = await asyncio.wait_for(
                    consumer.getone(),
                    timeout=BATCH_TIMEOUT_MS / 1000,
                )
                payload = json.loads(msg.value.decode())
                batch.append(payload)
            except asyncio.TimeoutError:
                pass  # flush on timeout below

            if len(batch) >= BATCH_SIZE or (batch and stop_event.is_set()):
                written = await write_batch(pool, batch)
                await consumer.commit()
                total_written += written
                logger.info(
                    "Flushed batch: %d messages → %d new rows (total written: %d)",
                    len(batch), written, total_written,
                )
                batch.clear()

    finally:
        # Flush remaining
        if batch:
            written = await write_batch(pool, batch)
            await consumer.commit()
            total_written += written
            logger.info("Final flush: %d messages → %d new rows", len(batch), written)

        await consumer.stop()
        logger.info("Consumer stopped. Total rows written: %d", total_written)


async def main() -> None:
    pool = await asyncpg.create_pool(POSTGRES_DSN, min_size=2, max_size=5)
    stop_event = asyncio.Event()

    # Graceful shutdown on SIGINT/SIGTERM
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    try:
        await consume(pool, stop_event)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
