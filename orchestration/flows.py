"""
orchestration/flows.py

Prefect flow for Phase 1:
  1. Run all scrapers → Kafka (producer)
  2. Consumer drains topic → Postgres (runs briefly after producer)
  3. Log scrape run stats to scrape_runs table

Run once:
    python -m orchestration.flows

Schedule (every 30 min):
    prefect deployment run job-ingestion/ingest
"""

from __future__ import annotations

import asyncio
import logging
import os
from datetime import datetime, timezone

import asyncpg
from prefect import flow, task, get_run_logger

# ── Config ────────────────────────────────────────────────────────────────
POSTGRES_DSN = os.getenv("POSTGRES_DSN", "postgresql://jobtracker:jobtracker@localhost:5432/jobtracker")

# How long to let the consumer drain after the producer finishes
CONSUMER_DRAIN_SECS = 30


# ── Tasks ─────────────────────────────────────────────────────────────────

@task(name="run-producer", retries=2, retry_delay_seconds=60)
async def run_producer() -> dict:
    """Run all scrapers and publish to Kafka."""
    from ingestion.producer import main as producer_main
    # producer.main() returns stats dict
    await producer_main()
    return {}


@task(name="drain-consumer", retries=1)
async def drain_consumer(drain_seconds: int = CONSUMER_DRAIN_SECS) -> None:
    """
    Let the Kafka consumer run for `drain_seconds` then stop gracefully.
    In production this consumer runs as a long-lived service;
    in this task we just let it process the backlog from this run.
    """
    import asyncio
    import asyncpg
    from ingestion.consumer import consume

    pool = await asyncpg.create_pool(POSTGRES_DSN, min_size=2, max_size=5)
    stop_event = asyncio.Event()

    async def stop_after(n: int) -> None:
        await asyncio.sleep(n)
        stop_event.set()

    await asyncio.gather(
        consume(pool, stop_event),
        stop_after(drain_seconds),
    )
    await pool.close()


@task(name="run-cdc", retries=1)
async def run_cdc_task(postings: list) -> dict:
    """Detect changes in freshly scraped postings and publish to job.changes topic."""
    from streaming.cdc import run_cdc
    return await run_cdc(postings)


@task(name="bootstrap-schemas")
def bootstrap_schemas_task() -> None:
    """Register Avro schemas with Schema Registry on startup."""
    try:
        from streaming.schema_registry import SchemaRegistryClient, bootstrap_schemas
        registry = SchemaRegistryClient()
        ids = bootstrap_schemas(registry)
        registry.close()
        get_run_logger().info("Schemas registered: %s", ids)
    except Exception as exc:
        get_run_logger().warning("Schema Registry unavailable (non-fatal): %s", exc)


@task(name="write-lake", retries=2, retry_delay_seconds=30)
async def write_lake(since_days: int = 1) -> dict:
    """Write new Postgres rows to the Parquet/Iceberg lake."""
    from storage.lake import run as lake_run
    return await lake_run(since_days=since_days)

@task(name="run-dbt")
def run_dbt(command: str = "run") -> None:
    import subprocess
    import sys
    from pathlib import Path

    dbt_bin = Path(sys.executable).parent / "dbt"
    result = subprocess.run(
        [str(dbt_bin), command, "--profiles-dir", ".", "--project-dir", "."],
        cwd="dbt",
        capture_output=True,
        text=True,
    )
    logger = get_run_logger()
    logger.info(result.stdout)
    if result.returncode != 0:
        logger.error(result.stderr)
        raise RuntimeError(f"dbt {command} failed:\n{result.stderr}")

@task(name="log-scrape-run")
async def log_scrape_run(started_at: datetime, status: str, error: str | None = None) -> None:
    pool = await asyncpg.create_pool(POSTGRES_DSN, min_size=1, max_size=2)
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO scrape_runs (source, started_at, finished_at, status, error)
            VALUES ($1, $2, $3, $4, $5)
            """,
            "all",
            started_at,
            datetime.now(timezone.utc),
            status,
            error,
        )
    await pool.close()


# ── Flow ──────────────────────────────────────────────────────────────────

@flow(name="job-ingestion", log_prints=True)
async def ingest() -> None:
    """
    Main ingestion flow:
      produce → drain consumer → log result
    """
    logger = get_run_logger()
    started_at = datetime.now(timezone.utc)
    logger.info("Ingestion flow started at %s", started_at.isoformat())

    try:
        bootstrap_schemas_task()
        await run_producer()
        await drain_consumer()
        await run_cdc_task([])   # CDC runs against DB state; postings list populated by producer stats in full impl
        await write_lake()
        
        run_dbt("run")
        run_dbt("snapshot")
        run_dbt("test")
        
        await log_scrape_run(started_at, status="success")
        logger.info("Ingestion flow complete")
    except Exception as exc:
        logger.error("Ingestion flow failed: %s", exc)
        await log_scrape_run(started_at, status="error", error=str(exc))
        raise


if __name__ == "__main__":
    asyncio.run(ingest())
