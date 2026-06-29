"""
tests/seed.py

Inserts a handful of fake job postings directly into Postgres.
Useful for smoke-testing the DB schema and later the API without
needing a full Kafka pipeline running.

Run:
    python -m tests.seed
"""

import asyncio
import json
import os
from datetime import datetime, timezone

import asyncpg

POSTGRES_DSN = os.getenv("POSTGRES_DSN", "postgresql://jobtracker:jobtracker@localhost:5432/jobtracker")

SAMPLE_JOBS = [
    {
        "fingerprint": "seed000000000001",
        "source": "greenhouse",
        "company": "Stripe",
        "title": "Senior Backend Engineer",
        "location": "San Francisco, CA",
        "remote": False,
        "url": "https://stripe.com/jobs/1",
        "description": "Work on payments infrastructure at scale.",
        "salary_raw": "$180k–$220k",
        "posted_at": datetime(2025, 5, 1, tzinfo=timezone.utc),
        "scraped_at": datetime.now(timezone.utc),
        "raw_payload": json.dumps({"gh_id": 1001}),
    },
    {
        "fingerprint": "seed000000000002",
        "source": "lever",
        "company": "OpenAI",
        "title": "Staff Data Engineer",
        "location": "Remote",
        "remote": True,
        "url": "https://openai.com/jobs/2",
        "description": "Build data pipelines for model training.",
        "salary_raw": "$200k–$280k",
        "posted_at": datetime(2025, 5, 10, tzinfo=timezone.utc),
        "scraped_at": datetime.now(timezone.utc),
        "raw_payload": json.dumps({"lever_id": "abc123"}),
    },
    {
        "fingerprint": "seed000000000003",
        "source": "github_jobs",
        "company": "Databricks",
        "title": "Software Engineer, Data Platform",
        "location": "Seattle, WA",
        "remote": False,
        "url": "https://databricks.com/jobs/3",
        "description": "Contribute to the open lakehouse.",
        "salary_raw": None,
        "posted_at": datetime(2025, 5, 15, tzinfo=timezone.utc),
        "scraped_at": datetime.now(timezone.utc),
        "raw_payload": json.dumps({"feed": "New Grad 2025"}),
    },
]

INSERT_SQL = """
INSERT INTO raw_job_postings
    (fingerprint, source, company, title, location, remote, url,
     description, salary_raw, posted_at, scraped_at, raw_payload)
VALUES
    ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
ON CONFLICT (fingerprint) DO NOTHING
"""


async def seed() -> None:
    pool = await asyncpg.create_pool(POSTGRES_DSN)
    async with pool.acquire() as conn:
        for job in SAMPLE_JOBS:
            await conn.execute(
                INSERT_SQL,
                job["fingerprint"], job["source"], job["company"], job["title"],
                job["location"], job["remote"], job["url"], job["description"],
                job["salary_raw"], job["posted_at"], job["scraped_at"], job["raw_payload"],
            )
    await pool.close()
    print(f"Seeded {len(SAMPLE_JOBS)} sample jobs.")


if __name__ == "__main__":
    asyncio.run(seed())
