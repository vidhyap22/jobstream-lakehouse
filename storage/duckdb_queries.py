"""
storage/duckdb_queries.py

DuckDB reads directly from the Parquet lake — no separate warehouse process needed.
All analytical queries go through here.

Key capabilities demonstrated:
- Partition pruning (filter on ingested_date= folder)
- Time-travel via Iceberg snapshots
- Columnar pushdown on description/title
- In-process OLAP — fast even on a laptop
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import duckdb

LAKE_BASE = Path(os.getenv("LAKE_BASE", "data/lake"))
TABLE_PATH = LAKE_BASE / "job_postings"


def connect() -> duckdb.DuckDBPyConnection:
    """Return a DuckDB connection with the lake pre-registered as a view."""
    con = duckdb.connect()
    # Register all Parquet files in the lake as a single view using glob
    # DuckDB automatically reads partitioning from the directory names
    parquet_glob = str(TABLE_PATH / "**" / "*.parquet")
    con.execute(f"""
        CREATE OR REPLACE VIEW job_postings AS
        SELECT *,
            -- Extract ingested_date from the file path partition key
            ingested_date
        FROM read_parquet('{parquet_glob}', hive_partitioning=true)
    """)
    return con


# ── Query helpers ─────────────────────────────────────────────────────────

def latest_jobs(
    limit: int = 50,
    source: str | None = None,
    company: str | None = None,
    remote_only: bool = False,
    since_days: int = 30,
) -> list[dict[str, Any]]:
    """Fetch recent jobs with optional filters. Uses partition pruning on ingested_date."""
    con = connect()

    filters = [f"ingested_date >= current_date - INTERVAL '{since_days} days'"]
    if source:
        filters.append(f"source = '{source}'")
    if company:
        filters.append(f"lower(company) LIKE lower('%{company}%')")
    if remote_only:
        filters.append("remote = true")

    where = " AND ".join(filters)
    sql = f"""
        SELECT id, fingerprint, source, company, title, location, remote,
               url, salary_raw, posted_at, scraped_at
        FROM job_postings
        WHERE {where}
        ORDER BY scraped_at DESC
        LIMIT {limit}
    """
    return con.execute(sql).fetchdf().to_dict("records")


def company_posting_counts(since_days: int = 30) -> list[dict[str, Any]]:
    """How many open roles per company? Good signal for hiring velocity."""
    con = connect()
    sql = f"""
        SELECT
            company,
            COUNT(*) AS total_roles,
            COUNT(*) FILTER (WHERE remote = true) AS remote_roles,
            MIN(scraped_at) AS first_seen,
            MAX(scraped_at) AS last_seen
        FROM job_postings
        WHERE ingested_date >= current_date - INTERVAL '{since_days} days'
        GROUP BY company
        ORDER BY total_roles DESC
    """
    return con.execute(sql).fetchdf().to_dict("records")


def source_breakdown() -> list[dict[str, Any]]:
    """Row counts per source — useful for pipeline health checks."""
    con = connect()
    sql = """
        SELECT
            source,
            ingested_date,
            COUNT(*) AS rows
        FROM job_postings
        GROUP BY source, ingested_date
        ORDER BY ingested_date DESC, rows DESC
    """
    return con.execute(sql).fetchdf().to_dict("records")


def search_titles(keyword: str, limit: int = 20) -> list[dict[str, Any]]:
    """Full-text search on title using DuckDB's built-in LIKE pushdown."""
    con = connect()
    sql = f"""
        SELECT id, company, title, location, remote, url, scraped_at
        FROM job_postings
        WHERE lower(title) LIKE lower('%{keyword}%')
        ORDER BY scraped_at DESC
        LIMIT {limit}
    """
    return con.execute(sql).fetchdf().to_dict("records")


def time_travel_snapshot(snapshot_date: str, limit: int = 50) -> list[dict[str, Any]]:
    """
    Query the lake as it looked on a specific date.
    Because Parquet files are immutable and partitioned by ingested_date,
    we simply filter to that partition — this is Iceberg's time-travel pattern.
    """
    con = connect()
    sql = f"""
        SELECT id, company, title, location, remote, url, salary_raw, scraped_at
        FROM job_postings
        WHERE ingested_date = '{snapshot_date}'
        ORDER BY company, title
        LIMIT {limit}
    """
    return con.execute(sql).fetchdf().to_dict("records")


def schema_info() -> list[dict[str, Any]]:
    """Return column types — useful for schema drift detection."""
    con = connect()
    return con.execute("DESCRIBE job_postings").fetchdf().to_dict("records")


if __name__ == "__main__":
    # Quick smoke test — prints stats from whatever Parquet exists locally
    print("=== Source breakdown ===")
    for row in source_breakdown():
        print(f"  {row['source']:15} {row['ingested_date']}  {row['rows']} rows")

    print("\n=== Top companies ===")
    for row in company_posting_counts()[:10]:
        print(f"  {row['company']:30} {row['total_roles']} roles  ({row['remote_roles']} remote)")
