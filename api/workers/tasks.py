"""
api/workers/tasks.py

Celery background tasks:
  - trigger_scrape: kick off a full ingestion run async
  - embed_posting: generate and store embedding for a single posting
  - embed_all_unembedded: batch embed all postings missing embeddings

Why Celery here vs Prefect:
  - Prefect orchestrates scheduled pipelines (every 30 min)
  - Celery handles on-demand tasks triggered by API requests
  - A user hitting POST /scrape/trigger shouldn't wait 2 minutes

Run worker:
    celery -A api.workers.tasks worker --loglevel=info
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone

from celery import Celery

logger = logging.getLogger(__name__)

CELERY_BROKER  = os.getenv("CELERY_BROKER",  "redis://localhost:6379/1")
CELERY_BACKEND = os.getenv("CELERY_BACKEND", "redis://localhost:6379/2")
POSTGRES_DSN   = os.getenv("POSTGRES_DSN",   "postgresql://jobtracker:jobtracker@localhost:5432/jobtracker")

celery_app = Celery(
    "job_tracker",
    broker=CELERY_BROKER,
    backend=CELERY_BACKEND,
)

celery_app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    task_track_started=True,
    task_acks_late=True,          # only ack after task completes (at-least-once)
    worker_prefetch_multiplier=1, # don't prefetch — tasks can be long-running
    result_expires=3600,          # keep results for 1 hour
)


# ── Task: trigger full ingestion pipeline ────────────────────────────────

@celery_app.task(bind=True, name="tasks.trigger_scrape", max_retries=2)
def trigger_scrape(self) -> dict:
    """
    Kick off a full scrape → CDC → lake → dbt pipeline.
    Returns stats dict. Long-running: poll task status via GET /tasks/{id}.
    """
    import asyncio

    task_id = self.request.id
    logger.info("trigger_scrape task_id=%s started", task_id)

    try:
        from ingestion.producer import main as producer_main
        stats = asyncio.run(producer_main())
        return {
            "task_id": task_id,
            "status": "success",
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "stats": stats or {},
        }
    except Exception as exc:
        logger.error("trigger_scrape failed: %s", exc)
        raise self.retry(exc=exc, countdown=60)


# ── Task: embed a single posting ─────────────────────────────────────────

@celery_app.task(name="tasks.embed_posting", max_retries=3)
def embed_posting(fingerprint: str) -> dict:
    """
    Generate and store a pgvector embedding for one job posting.
    Called automatically after new postings are consumed.
    """
    import asyncio
    import asyncpg

    async def _embed():
        pool = await asyncpg.create_pool(POSTGRES_DSN)
        try:
            # Fetch posting text
            async with pool.acquire() as conn:
                row = await conn.fetchrow(
                    "SELECT title, company, description FROM raw_job_postings WHERE fingerprint = $1",
                    fingerprint,
                )
            if not row:
                return {"fingerprint": fingerprint, "status": "not_found"}

            # Build embedding input: title weighted 3x, company 2x, description 1x
            text = " ".join([
                (row["title"] or "") * 3,
                (row["company"] or "") * 2,
                (row["description"] or "")[:500],   # truncate long descriptions
            ]).strip()

            if not text:
                return {"fingerprint": fingerprint, "status": "no_text"}

            # Generate embedding
            try:
                from sentence_transformers import SentenceTransformer
                model = SentenceTransformer("all-MiniLM-L6-v2")
                vec = model.encode(text, normalize_embeddings=True).tolist()
            except ImportError:
                logger.warning("sentence-transformers not installed, skipping embed")
                return {"fingerprint": fingerprint, "status": "model_unavailable"}

            # Store in pgvector
            vec_str = f"[{','.join(str(x) for x in vec)}]"
            async with pool.acquire() as conn:
                await conn.execute(
                    """
                    INSERT INTO job_embeddings (fingerprint, embedding)
                    VALUES ($1, $2::vector)
                    ON CONFLICT (fingerprint) DO UPDATE SET
                        embedding = EXCLUDED.embedding,
                        embedded_at = NOW()
                    """,
                    fingerprint,
                    vec_str,
                )
            return {"fingerprint": fingerprint, "status": "embedded"}

        finally:
            await pool.close()

    return asyncio.run(_embed())


# ── Task: batch embed all postings missing embeddings ────────────────────

@celery_app.task(name="tasks.embed_all_unembedded")
def embed_all_unembedded(batch_size: int = 100) -> dict:
    """
    Find all job postings without embeddings and enqueue embed_posting tasks.
    Safe to run repeatedly (idempotent).
    """
    import asyncio
    import asyncpg

    async def _fetch_unembedded() -> list[str]:
        pool = await asyncpg.create_pool(POSTGRES_DSN)
        async with pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT j.fingerprint
                FROM raw_job_postings j
                LEFT JOIN job_embeddings e USING (fingerprint)
                WHERE e.fingerprint IS NULL
                LIMIT $1
                """,
                batch_size,
            )
        await pool.close()
        return [r["fingerprint"] for r in rows]

    fingerprints = asyncio.run(_fetch_unembedded())

    # Fan out individual embed tasks
    for fp in fingerprints:
        embed_posting.delay(fp)

    logger.info("Enqueued %d embed tasks", len(fingerprints))
    return {"enqueued": len(fingerprints)}
