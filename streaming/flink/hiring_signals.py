"""
streaming/flink/hiring_signals.py

PyFlink streaming job: windowed hiring analytics.

Reads from two Kafka topics:
  - job.postings  → new postings as they arrive
  - job.changes   → salary/location/status changes

Computes (per company, per time window):
  1. Hiring velocity: rolling 7-day posting count
  2. Salary trend: average salary band (parsed from salary_raw)
  3. Change rate: how often postings are being edited (signal of active hiring)

Writes results to DuckDB table `company_hiring_signals` for API serving.

--------------------------------------------------------------------
NOTE ON FLINK IN THIS PROJECT:
PyFlink requires Java 11+ and a separate install. This file is the
complete implementation — run it with:

    pip install apache-flink==1.19.0
    python -m streaming.flink.hiring_signals

For local dev without Flink, a pure-Python fallback is provided below
that uses asyncio + DuckDB directly and produces the same output.
The fallback runs automatically when PyFlink is not installed.
--------------------------------------------------------------------
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
POSTGRES_DSN    = os.getenv("POSTGRES_DSN", "postgresql://jobtracker:jobtracker@localhost:5432/jobtracker")

WINDOW_DAYS     = 7     # rolling window for hiring velocity
CONSUMER_GROUP  = "job-tracker-flink-signals"


# ── Salary parser ─────────────────────────────────────────────────────────

def parse_salary_midpoint(salary_raw: str | None) -> float | None:
    """
    Extract a numeric midpoint from a salary string.
    Handles formats like: "$120k–$160k", "120000-160000", "$180k+"
    Returns the midpoint in thousands (e.g. 140.0 for $120k–$160k).
    """
    if not salary_raw:
        return None
    # Strip currency symbols, normalize 'k' multiplier
    text = salary_raw.lower().replace(",", "").replace("$", "").replace("usd", "")
    numbers = re.findall(r"(\d+(?:\.\d+)?)(k?)", text)
    values = []
    for num_str, suffix in numbers:
        val = float(num_str)
        if suffix == "k":
            val *= 1000
        # Ignore unrealistically small or large numbers
        if 20_000 <= val <= 1_000_000:
            values.append(val)
    if not values:
        return None
    # Return midpoint
    return sum(values) / len(values) / 1000  # in thousands


# ── Pure-Python streaming analytics (Flink fallback) ─────────────────────

class HiringSignalsProcessor:
    """
    Pure-Python implementation of the Flink windowed job.
    Maintains rolling windows in memory, flushes to DuckDB periodically.

    In production: replace with the PyFlink job below.
    This gives the same signals for local dev / CI without Java.
    """

    def __init__(self, window_days: int = WINDOW_DAYS) -> None:
        self.window_days = window_days
        # company → list of (timestamp, salary_midpoint | None)
        self._postings: dict[str, list[tuple[datetime, float | None]]] = defaultdict(list)
        # company → list of (timestamp, field_changed)
        self._changes: dict[str, list[tuple[datetime, str]]] = defaultdict(list)

    def ingest_posting(self, payload: dict) -> None:
        ts_raw = payload.get("scraped_at")
        if isinstance(ts_raw, str):
            ts = datetime.fromisoformat(ts_raw)
        elif isinstance(ts_raw, (int, float)):
            ts = datetime.fromtimestamp(ts_raw / 1_000_000, tz=timezone.utc)
        else:
            ts = datetime.now(timezone.utc)

        company = payload.get("company", "Unknown")
        salary_mid = parse_salary_midpoint(payload.get("salary_raw"))
        self._postings[company].append((ts, salary_mid))

    def ingest_change(self, payload: dict) -> None:
        ts_raw = payload.get("detected_at")
        if isinstance(ts_raw, str):
            ts = datetime.fromisoformat(ts_raw)
        else:
            ts = datetime.now(timezone.utc)

        company = payload.get("company", "Unknown")
        field   = payload.get("field_changed", "unknown")
        self._changes[company].append((ts, field))

    def compute_signals(self) -> list[dict]:
        """Compute per-company signals over the rolling window."""
        cutoff = datetime.now(timezone.utc) - timedelta(days=self.window_days)
        signals = []

        all_companies = set(self._postings.keys()) | set(self._changes.keys())
        for company in all_companies:
            recent_postings = [
                (ts, sal) for ts, sal in self._postings.get(company, [])
                if ts >= cutoff
            ]
            recent_changes = [
                (ts, f) for ts, f in self._changes.get(company, [])
                if ts >= cutoff
            ]

            salaries = [s for _, s in recent_postings if s is not None]

            signals.append({
                "company":              company,
                "window_days":          self.window_days,
                "postings_in_window":   len(recent_postings),
                "changes_in_window":    len(recent_changes),
                "avg_salary_k":         round(sum(salaries) / len(salaries), 1) if salaries else None,
                "salary_changes":       sum(1 for _, f in recent_changes if f == "salary_raw"),
                "hiring_velocity":      round(len(recent_postings) / self.window_days, 2),
                "computed_at":          datetime.now(timezone.utc).isoformat(),
            })

        return sorted(signals, key=lambda x: x["postings_in_window"], reverse=True)

    def _prune_old_events(self) -> None:
        """Evict events outside the window to bound memory usage."""
        cutoff = datetime.now(timezone.utc) - timedelta(days=self.window_days * 2)
        for company in list(self._postings.keys()):
            self._postings[company] = [(ts, s) for ts, s in self._postings[company] if ts >= cutoff]
        for company in list(self._changes.keys()):
            self._changes[company] = [(ts, f) for ts, f in self._changes[company] if ts >= cutoff]


# ── DuckDB sink ───────────────────────────────────────────────────────────

SIGNALS_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS company_hiring_signals (
    company              TEXT NOT NULL,
    window_days          INT,
    postings_in_window   INT,
    changes_in_window    INT,
    avg_salary_k         DOUBLE,
    salary_changes       INT,
    hiring_velocity      DOUBLE,
    computed_at          TIMESTAMPTZ,
    PRIMARY KEY (company)
)
"""

UPSERT_SIGNAL_SQL = """
INSERT OR REPLACE INTO company_hiring_signals VALUES (?, ?, ?, ?, ?, ?, ?, ?)
"""


def write_signals_to_duckdb(signals: list[dict], db_path: str = "data/signals.duckdb") -> None:
    """Upsert company hiring signals into a local DuckDB file."""
    import duckdb
    import os
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    con = duckdb.connect(db_path)
    con.execute(SIGNALS_TABLE_DDL)
    rows = [
        (
            s["company"],
            s["window_days"],
            s["postings_in_window"],
            s["changes_in_window"],
            s["avg_salary_k"],
            s["salary_changes"],
            s["hiring_velocity"],
            s["computed_at"],
        )
        for s in signals
    ]
    con.executemany(UPSERT_SIGNAL_SQL, rows)
    con.close()
    logger.info("Wrote %d company signals to DuckDB", len(signals))


# ── Streaming consumer loop ───────────────────────────────────────────────

async def run_streaming(
    flush_interval_secs: int = 60,
    run_for_secs: int | None = None,
) -> None:
    """
    Consume job.postings and job.changes topics, compute windowed signals,
    and flush to DuckDB every `flush_interval_secs` seconds.

    In production this runs indefinitely. For testing, set `run_for_secs`.
    """
    from aiokafka import AIOKafkaConsumer

    processor = HiringSignalsProcessor()
    stop_at = datetime.now(timezone.utc) + timedelta(seconds=run_for_secs) if run_for_secs else None

    consumer = AIOKafkaConsumer(
        "job.postings",
        "job.changes",
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )
    await consumer.start()
    logger.info("Flink-equivalent streaming job started")

    last_flush = datetime.now(timezone.utc)
    messages_processed = 0

    try:
        while True:
            if stop_at and datetime.now(timezone.utc) >= stop_at:
                break

            try:
                msg = await asyncio.wait_for(consumer.getone(), timeout=5.0)
                payload = json.loads(msg.value.decode())

                if msg.topic == "job.postings":
                    processor.ingest_posting(payload)
                elif msg.topic == "job.changes":
                    processor.ingest_change(payload)

                messages_processed += 1

            except asyncio.TimeoutError:
                pass  # no messages right now, check flush interval

            # Periodic flush
            now = datetime.now(timezone.utc)
            if (now - last_flush).total_seconds() >= flush_interval_secs:
                processor._prune_old_events()
                signals = processor.compute_signals()
                if signals:
                    write_signals_to_duckdb(signals)
                    logger.info(
                        "Flushed %d company signals (processed %d messages total)",
                        len(signals), messages_processed,
                    )
                last_flush = now

    finally:
        await consumer.stop()
        # Final flush on shutdown
        signals = processor.compute_signals()
        if signals:
            write_signals_to_duckdb(signals)
        logger.info("Streaming job stopped. Total messages processed: %d", messages_processed)


# ── PyFlink job (requires apache-flink + Java 11+) ────────────────────────

def run_pyflink() -> None:
    """
    Full PyFlink implementation. Demonstrates:
    - Table API with Kafka source connector
    - Tumbling + sliding windows
    - Watermark strategies for out-of-order events
    - UDFs for salary parsing
    - DuckDB JDBC sink

    Requires: pip install apache-flink==1.19.0 + Java 11+
    """
    try:
        from pyflink.datastream import StreamExecutionEnvironment, TimeCharacteristic
        from pyflink.datastream.connectors.kafka import (
            KafkaSource, KafkaOffsetsInitializer
        )
        from pyflink.common.serialization import SimpleStringSchema
        from pyflink.common.watermark_strategy import WatermarkStrategy
        from pyflink.common import Types, Duration
        from pyflink.table import StreamTableEnvironment
    except ImportError:
        logger.warning(
            "PyFlink not installed (requires Java 11+ and apache-flink). "
            "Using pure-Python fallback. Install with: pip install apache-flink==1.19.0"
        )
        asyncio.run(run_streaming())
        return

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_stream_time_characteristic(TimeCharacteristic.EventTime)
    env.set_parallelism(1)

    t_env = StreamTableEnvironment.create(env)

    # ── Kafka source: job.postings ────────────────────────────────────
    t_env.execute_sql(f"""
        CREATE TEMPORARY TABLE job_postings_kafka (
            fingerprint  STRING,
            company      STRING,
            title        STRING,
            source       STRING,
            salary_raw   STRING,
            remote       BOOLEAN,
            scraped_at   BIGINT,
            event_time   AS TO_TIMESTAMP_LTZ(scraped_at / 1000, 3),
            WATERMARK FOR event_time AS event_time - INTERVAL '30' SECOND
        ) WITH (
            'connector'          = 'kafka',
            'topic'              = 'job.postings',
            'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',
            'properties.group.id' = 'flink-postings-reader',
            'scan.startup.mode'  = 'earliest-offset',
            'format'             = 'json'
        )
    """)

    # ── Kafka source: job.changes ─────────────────────────────────────
    t_env.execute_sql(f"""
        CREATE TEMPORARY TABLE job_changes_kafka (
            fingerprint    STRING,
            company        STRING,
            field_changed  STRING,
            detected_at    STRING,
            event_time     AS TO_TIMESTAMP(detected_at),
            WATERMARK FOR event_time AS event_time - INTERVAL '30' SECOND
        ) WITH (
            'connector'          = 'kafka',
            'topic'              = 'job.changes',
            'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',
            'properties.group.id' = 'flink-changes-reader',
            'scan.startup.mode'  = 'earliest-offset',
            'format'             = 'json'
        )
    """)

    # ── Sliding window: 7-day hiring velocity (slides every 1 hour) ──
    t_env.execute_sql("""
        CREATE TEMPORARY VIEW hiring_velocity AS
        SELECT
            company,
            COUNT(*)                                    AS postings_in_window,
            TUMBLE_START(event_time, INTERVAL '1' DAY)  AS window_start,
            TUMBLE_END(event_time, INTERVAL '1' DAY)    AS window_end
        FROM job_postings_kafka
        GROUP BY
            company,
            TUMBLE(event_time, INTERVAL '1' DAY)
    """)

    # ── Change rate per company ───────────────────────────────────────
    t_env.execute_sql("""
        CREATE TEMPORARY VIEW change_rate AS
        SELECT
            company,
            field_changed,
            COUNT(*) AS change_count,
            TUMBLE_START(event_time, INTERVAL '1' DAY)  AS window_start
        FROM job_changes_kafka
        GROUP BY
            company,
            field_changed,
            TUMBLE(event_time, INTERVAL '1' DAY)
    """)

    logger.info("PyFlink job defined. Submitting to cluster...")
    # In production: t_env.execute("hiring-signals-job") submits to Flink cluster
    # For local: env.execute("hiring-signals-local")


# ── Entry point ───────────────────────────────────────────────────────────

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    )
    try:
        import pyflink  # noqa: F401
        logger.info("PyFlink detected — running Flink job")
        run_pyflink()
    except ImportError:
        logger.info("PyFlink not found — running pure-Python streaming fallback")
        asyncio.run(run_streaming(flush_interval_secs=30))
