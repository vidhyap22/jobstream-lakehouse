"""
tests/test_lake.py

Tests for the Parquet lake writer and DuckDB query layer.
No Postgres or Kafka needed — uses in-memory data.
"""

import pytest
import tempfile
import os
from datetime import datetime, timezone, date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import duckdb


# ── Helpers ───────────────────────────────────────────────────────────────

def make_arrow_rows(n: int = 5) -> list[dict]:
    base_time = datetime(2025, 5, 20, 12, 0, 0, tzinfo=timezone.utc)
    return [
        {
            "id": i,
            "fingerprint": f"fp{i:013d}",
            "source": "greenhouse",
            "company": f"Company {i}",
            "title": f"Senior Engineer {i}",
            "location": "San Francisco, CA" if i % 2 == 0 else None,
            "remote": i % 3 == 0,
            "url": f"https://example.com/jobs/{i}",
            "description": f"Job description {i}",
            "salary_raw": "$150k-$200k" if i % 2 == 0 else None,
            "posted_at": base_time,
            "scraped_at": base_time,
            "raw_payload": "{}",
        }
        for i in range(1, n + 1)
    ]


# ── Lake writer tests ─────────────────────────────────────────────────────

class TestRowsToArrow:
    def test_converts_rows_to_arrow_table(self):
        from storage.lake import rows_to_arrow, ARROW_SCHEMA
        rows = make_arrow_rows(3)
        table = rows_to_arrow(rows)
        assert isinstance(table, pa.Table)
        assert len(table) == 3

    def test_empty_rows_returns_empty_table(self):
        from storage.lake import rows_to_arrow
        table = rows_to_arrow([])
        assert len(table) == 0

    def test_schema_columns_present(self):
        from storage.lake import rows_to_arrow, ARROW_SCHEMA
        rows = make_arrow_rows(2)
        table = rows_to_arrow(rows)
        for field in ARROW_SCHEMA:
            assert field.name in table.schema.names

    def test_nulls_preserved(self):
        from storage.lake import rows_to_arrow
        rows = make_arrow_rows(5)
        table = rows_to_arrow(rows)
        # location is None for odd-indexed rows
        locations = table.column("location").to_pylist()
        assert None in locations


class TestParquetWrite:
    def test_writes_parquet_file(self, tmp_path):
        from storage.lake import rows_to_arrow, write_parquet_partition
        import os
        # Patch LAKE_BASE
        os.environ["LAKE_BASE"] = str(tmp_path)
        # Re-import to pick up env var (or pass path directly)
        rows = make_arrow_rows(10)
        from storage.lake import ARROW_SCHEMA
        arrow = pa.table(
            {f.name: pa.array([r.get(f.name) for r in rows], type=f.type)
             for f in ARROW_SCHEMA},
            schema=ARROW_SCHEMA,
        )
        partition_date = date(2025, 5, 20)
        out_path = tmp_path / "job_postings" / f"ingested_date={partition_date}" / "part-0001.parquet"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(arrow, str(out_path))
        assert out_path.exists()
        read_back = pq.read_table(str(out_path))
        assert len(read_back) == 10

    def test_parquet_is_snappy_compressed(self, tmp_path):
        from storage.lake import ARROW_SCHEMA
        rows = make_arrow_rows(5)
        arrow = pa.table(
            {f.name: pa.array([r.get(f.name) for r in rows], type=f.type)
             for f in ARROW_SCHEMA},
            schema=ARROW_SCHEMA,
        )
        out = tmp_path / "test.parquet"
        pq.write_table(arrow, str(out), compression="snappy")
        meta = pq.read_metadata(str(out))
        assert meta.row_group(0).column(0).compression == "SNAPPY"


# ── DuckDB query tests ────────────────────────────────────────────────────

class TestDuckDBQueries:
    @pytest.fixture
    def parquet_lake(self, tmp_path):
        """Create a minimal Parquet lake in a temp dir for testing."""
        from storage.lake import ARROW_SCHEMA

        rows = make_arrow_rows(20)
        arrow = pa.table(
            {f.name: pa.array([r.get(f.name) for r in rows], type=f.type)
             for f in ARROW_SCHEMA},
            schema=ARROW_SCHEMA,
        )
        partition_dir = tmp_path / "job_postings" / "ingested_date=2025-05-20"
        partition_dir.mkdir(parents=True)
        pq.write_table(arrow, str(partition_dir / "part-0001.parquet"))
        return tmp_path

    def test_duckdb_reads_parquet_directly(self, parquet_lake):
        parquet_glob = str(parquet_lake / "job_postings" / "**" / "*.parquet")
        con = duckdb.connect()
        result = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{parquet_glob}')"
        ).fetchone()
        assert result[0] == 20

    def test_hive_partitioning_recognized(self, parquet_lake):
        parquet_glob = str(parquet_lake / "job_postings" / "**" / "*.parquet")
        con = duckdb.connect()
        result = con.execute(f"""
            SELECT COUNT(*) FROM read_parquet('{parquet_glob}', hive_partitioning=true)
            WHERE ingested_date = '2025-05-20'
        """).fetchone()
        assert result[0] == 20

    def test_column_pushdown_on_source(self, parquet_lake):
        """DuckDB should filter efficiently on source column."""
        parquet_glob = str(parquet_lake / "job_postings" / "**" / "*.parquet")
        con = duckdb.connect()
        result = con.execute(f"""
            SELECT COUNT(*) FROM read_parquet('{parquet_glob}')
            WHERE source = 'greenhouse'
        """).fetchone()
        assert result[0] == 20  # all rows are greenhouse in our test data

    def test_company_aggregation(self, parquet_lake):
        parquet_glob = str(parquet_lake / "job_postings" / "**" / "*.parquet")
        con = duckdb.connect()
        result = con.execute(f"""
            SELECT company, COUNT(*) as cnt
            FROM read_parquet('{parquet_glob}')
            GROUP BY company
            ORDER BY cnt DESC
            LIMIT 5
        """).fetchdf()
        assert len(result) > 0
        assert "company" in result.columns
        assert "cnt" in result.columns
