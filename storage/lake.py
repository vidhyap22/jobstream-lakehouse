"""
storage/lake.py

Writes job postings from Postgres into a partitioned Parquet/Iceberg lake.

Layout:
    data/lake/
    └── job_postings/
        └── ingested_date=2025-05-20/
            └── part-0001.parquet

PyIceberg manages the catalog (local SQLite for dev, swap to REST/Glue/Hive for prod).
DuckDB reads from this path directly for fast OLAP.

Run:
    python -m storage.lake
"""

from __future__ import annotations

import logging
import os
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import asyncpg
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    BooleanType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import DayTransform

logger = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────
POSTGRES_DSN  = os.getenv("POSTGRES_DSN", "postgresql://jobtracker:jobtracker@localhost:5432/jobtracker")
LAKE_BASE     = Path(os.getenv("LAKE_BASE", "data/lake"))
CATALOG_URI   = os.getenv("CATALOG_URI", f"sqlite:///{LAKE_BASE}/catalog.db")
NAMESPACE     = "job_tracker"
TABLE_NAME    = "job_postings"


# ── Iceberg schema (mirrors raw_job_postings, typed) ──────────────────────
ICEBERG_SCHEMA = Schema(
    NestedField(1,  "id",           LongType(),      required=True),
    NestedField(2,  "fingerprint",  StringType(),    required=True),
    NestedField(3,  "source",       StringType(),    required=True),
    NestedField(4,  "company",      StringType(),    required=True),
    NestedField(5,  "title",        StringType(),    required=True),
    NestedField(6,  "location",     StringType(),    required=False),
    NestedField(7,  "remote",       BooleanType(),   required=False),
    NestedField(8,  "url",          StringType(),    required=True),
    NestedField(9,  "description",  StringType(),    required=False),
    NestedField(10, "salary_raw",   StringType(),    required=False),
    NestedField(11, "posted_at",    TimestamptzType(), required=False),
    NestedField(12, "scraped_at",   TimestamptzType(), required=True),
    NestedField(13, "raw_payload",  StringType(),    required=False),
)
# Partition by scraped_at date (day granularity) — enables partition pruning
PARTITION_SPEC = PartitionSpec(
    PartitionField(source_id=12, field_id=1000, transform=DayTransform(), name="ingested_date")
)

# PyArrow schema for writing Parquet
ARROW_SCHEMA = pa.schema([
    pa.field("id",          pa.int64(),     nullable=False),
    pa.field("fingerprint", pa.string(),    nullable=False),
    pa.field("source",      pa.string(),    nullable=False),
    pa.field("company",     pa.string(),    nullable=False),
    pa.field("title",       pa.string(),    nullable=False),
    pa.field("location",    pa.string(),    nullable=True),
    pa.field("remote",      pa.bool_(),     nullable=True),
    pa.field("url",         pa.string(),    nullable=False),
    pa.field("description", pa.string(),    nullable=True),
    pa.field("salary_raw",  pa.string(),    nullable=True),
    pa.field("posted_at",   pa.timestamp("us", tz="UTC"), nullable=True),
    pa.field("scraped_at",  pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("raw_payload", pa.string(),    nullable=True),
])


# ── Catalog + Table setup ─────────────────────────────────────────────────

def get_catalog() -> SqlCatalog:
    LAKE_BASE.mkdir(parents=True, exist_ok=True)
    return SqlCatalog(
        "job_tracker_catalog",
        **{
            "uri": CATALOG_URI,
            "warehouse": str(LAKE_BASE),
        },
    )


def ensure_table(catalog: SqlCatalog):
    """Create namespace + table if they don't exist."""
    try:
        catalog.create_namespace(NAMESPACE)
    except Exception:
        pass  # already exists

    full_name = f"{NAMESPACE}.{TABLE_NAME}"
    try:
        return catalog.load_table(full_name)
    except Exception:
        logger.info("Creating Iceberg table %s", full_name)
        return catalog.create_table(
            identifier=full_name,
            schema=ICEBERG_SCHEMA,
            partition_spec=PARTITION_SPEC,
            properties={"write.parquet.compression-codec": "snappy"},
        )


# ── Fetch from Postgres ───────────────────────────────────────────────────

FETCH_SQL = """
SELECT
    id, fingerprint, source, company, title, location, remote, url,
    description, salary_raw,
    posted_at AT TIME ZONE 'UTC' AS posted_at,
    scraped_at AT TIME ZONE 'UTC' AS scraped_at,
    raw_payload::text AS raw_payload
FROM raw_job_postings
WHERE scraped_at >= $1
ORDER BY scraped_at
"""


async def fetch_rows(since: datetime) -> list[dict]:
    pool = await asyncpg.create_pool(POSTGRES_DSN)
    async with pool.acquire() as conn:
        rows = await conn.fetch(FETCH_SQL, since)
    await pool.close()
    return [dict(r) for r in rows]


# ── Write to lake ─────────────────────────────────────────────────────────

def rows_to_arrow(rows: list[dict]) -> pa.Table:
    """Convert Postgres rows → PyArrow table."""
    if not rows:
        return pa.table({f.name: pa.array([], type=f.type) for f in ARROW_SCHEMA}, schema=ARROW_SCHEMA)

    cols: dict[str, list] = {f.name: [] for f in ARROW_SCHEMA}
    for row in rows:
        for field in ARROW_SCHEMA:
            cols[field.name].append(row.get(field.name))

    arrays = {}
    for field in ARROW_SCHEMA:
        arrays[field.name] = pa.array(cols[field.name], type=field.type)

    return pa.table(arrays, schema=ARROW_SCHEMA)


def write_parquet_partition(table: pa.Table, partition_date: date) -> Path:
    """Write a single date partition to Parquet."""
    partition_dir = LAKE_BASE / TABLE_NAME / f"ingested_date={partition_date}"
    partition_dir.mkdir(parents=True, exist_ok=True)
    out_path = partition_dir / "part-0001.parquet"
    pq.write_table(
        table,
        str(out_path),
        compression="snappy",
        row_group_size=100_000,
    )
    logger.info("Wrote %d rows → %s", len(table), out_path)
    return out_path


def append_to_iceberg(iceberg_table, arrow_table: pa.Table) -> None:
    """Append arrow_table to the Iceberg table (creates new snapshot)."""
    if len(arrow_table) == 0:
        logger.info("No rows to append to Iceberg")
        return
    iceberg_table.append(arrow_table)
    logger.info("Appended %d rows to Iceberg table (snapshot created)", len(arrow_table))


# ── Main ──────────────────────────────────────────────────────────────────

async def run(since_days: int = 1) -> dict:
    """
    Main entry point. Fetches rows from Postgres added in the last `since_days`
    days, writes partitioned Parquet, and appends to Iceberg.
    """
    import asyncio
    from datetime import timedelta

    since = datetime.now(timezone.utc) - timedelta(days=since_days)
    logger.info("Fetching rows scraped since %s", since.isoformat())

    rows = await fetch_rows(since)
    if not rows:
        logger.info("No new rows since %s", since.isoformat())
        return {"rows": 0, "partitions": 0}

    logger.info("Fetched %d rows from Postgres", len(rows))

    # Group by date for partitioned writes
    from collections import defaultdict
    by_date: dict[date, list[dict]] = defaultdict(list)
    for row in rows:
        scraped_date = row["scraped_at"].date() if row["scraped_at"] else date.today()
        by_date[scraped_date].append(row)

    catalog = get_catalog()
    iceberg_tbl = ensure_table(catalog)

    all_arrow = rows_to_arrow(rows)
    partitions_written = 0

    for partition_date, partition_rows in sorted(by_date.items()):
        arrow = rows_to_arrow(partition_rows)
        write_parquet_partition(arrow, partition_date)
        partitions_written += 1

    # Append full batch to Iceberg (it handles partitioning internally)
    append_to_iceberg(iceberg_tbl, all_arrow)

    return {"rows": len(rows), "partitions": partitions_written}


if __name__ == "__main__":
    import asyncio
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s — %(message)s")
    result = asyncio.run(run(since_days=7))
    print(f"Lake write complete: {result}")
