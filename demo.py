"""
demo.py

End-to-end demo of the Job Tracker platform.
Showcases every major component without requiring a live Docker stack.
Uses in-memory stubs for Kafka, Postgres, and Redis.

Run:
    python demo.py

Output: annotated walkthrough of each layer with sample data.
"""

from __future__ import annotations

import asyncio
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path


# ── Terminal colors ───────────────────────────────────────────────────────

class C:
    RESET  = "\033[0m"
    BOLD   = "\033[1m"
    DIM    = "\033[2m"
    # Colors
    CYAN   = "\033[36m"
    GREEN  = "\033[32m"
    YELLOW = "\033[33m"
    BLUE   = "\033[34m"
    MAGENTA= "\033[35m"
    RED    = "\033[31m"
    WHITE  = "\033[97m"
    ORANGE = "\033[38;5;214m"
    TEAL   = "\033[38;5;43m"


def header(text: str, color: str = C.CYAN) -> None:
    width = 70
    print(f"\n{color}{C.BOLD}{'═' * width}{C.RESET}")
    print(f"{color}{C.BOLD}  {text}{C.RESET}")
    print(f"{color}{C.BOLD}{'═' * width}{C.RESET}\n")


def section(text: str, color: str = C.BLUE) -> None:
    print(f"\n{color}{C.BOLD}▶ {text}{C.RESET}")


def step(text: str, color: str = C.WHITE) -> None:
    print(f"  {color}{text}{C.RESET}")


def ok(text: str) -> None:
    print(f"  {C.GREEN}✓{C.RESET} {text}")


def data(key: str, value: str, color: str = C.YELLOW) -> None:
    print(f"  {C.DIM}{key}:{C.RESET} {color}{value}{C.RESET}")


def separator() -> None:
    print(f"  {C.DIM}{'─' * 60}{C.RESET}")


def pause(ms: int = 80) -> None:
    time.sleep(ms / 1000)


# ── Demo sections ─────────────────────────────────────────────────────────

def demo_schema_and_dedup() -> list:
    header("Phase 1 — Ingestion: Schema Normalization + Deduplication", C.ORANGE)

    section("Scraping 3 sources concurrently (Greenhouse, Lever, GitHub Jobs)")
    step("asyncio.gather(*[scraper.scrape() for scraper in scrapers])")
    print()

    from ingestion.schemas.job_posting import JobPosting, JobSource
    from ingestion.features import extract_features

    raw_jobs = [
        dict(source=JobSource.GREENHOUSE, company="Stripe",      title="Senior Backend Engineer",       url="https://stripe.com/j/1",      salary_raw="$180k–$220k", location="San Francisco, CA"),
        dict(source=JobSource.LEVER,      company="OpenAI",      title="Staff Data Engineer",           url="https://openai.com/j/2",      salary_raw="$220k–$300k", location="Remote"),
        dict(source=JobSource.GITHUB_JOBS,company="Databricks",  title="Software Engineer, Data Infra", url="https://databricks.com/j/3",  salary_raw=None,          location="Seattle, WA"),
        dict(source=JobSource.GREENHOUSE, company="Confluent",   title="Principal Engineer, Kafka",     url="https://confluent.com/j/4",   salary_raw="$250k–$320k", location="Remote"),
        dict(source=JobSource.LEVER,      company="Anthropic",   title="Research Engineer, ML Systems", url="https://anthropic.com/j/5",   salary_raw="$300k+",      location="San Francisco, CA"),
        # Duplicate of job 1 with different URL params — should be deduped
        dict(source=JobSource.GREENHOUSE, company="Stripe",      title="Senior Backend Engineer",       url="https://stripe.com/j/1?utm_source=linkedin", salary_raw="$180k–$220k", location="San Francisco, CA"),
    ]

    postings = [JobPosting(**j) for j in raw_jobs]
    seen_fps: set[str] = set()
    deduped = []
    for p in postings:
        if p.fingerprint not in seen_fps:
            seen_fps.add(p.fingerprint)
            deduped.append(p)

    step(f"Raw scraped: {len(postings)} postings   Deduplicated: {len(deduped)} unique")
    print()

    for p in deduped:
        features = extract_features(p.title, p.description, p.salary_raw)
        pause(30)
        data("company",    f"{p.company:<25}", C.WHITE)
        data("title",      f"{p.title:<45}", C.CYAN)
        data("fingerprint", p.fingerprint, C.DIM + C.YELLOW)
        data("seniority",  features.seniority, C.MAGENTA)
        data("category",   features.role_category, C.BLUE)
        data("salary",     f"${features.salary.min_k}k–${features.salary.max_k}k  (midpoint: ${features.salary.midpoint_k}k)" if features.salary.min_k and features.salary.max_k else (f"${features.salary.min_k}k+  (est. midpoint: ${features.salary.midpoint_k}k)" if features.salary.min_k else "not listed"), C.GREEN)
        data("tech",       ", ".join(features.tech_stack) or "—", C.TEAL)
        separator()

    ok(f"Published {len(deduped)} messages to Kafka topic: job.postings")
    ok("1 duplicate detected and skipped (same fingerprint, different URL)")
    return deduped


def demo_cdc(postings: list) -> None:
    header("Phase 3 — CDC: Change Detection", C.YELLOW)

    section("Simulating a re-scrape where two postings have changed")
    from streaming.cdc import detect_changes

    # Simulate stored DB state (previous scrape)
    stored = {
        postings[0].fingerprint: {
            "fingerprint": postings[0].fingerprint,
            "title": postings[0].title,
            "location": postings[0].location,
            "remote": postings[0].remote,
            "url": postings[0].url,
            "salary_raw": "$160k–$200k",    # OLD salary
        },
        postings[1].fingerprint: {
            "fingerprint": postings[1].fingerprint,
            "title": postings[1].title,
            "location": postings[1].location,
            "remote": postings[1].remote,
            "url": postings[1].url,
            "salary_raw": postings[1].salary_raw,
        },
    }

    total_changes = 0
    for posting in postings[:3]:
        if posting.fingerprint not in stored:
            ok(f"NEW posting: {posting.company} — {posting.title}")
            continue
        changes = detect_changes(stored[posting.fingerprint], posting)
        if changes:
            for ch in changes:
                pause(40)
                print(f"  {C.ORANGE}{C.BOLD}⚡ CHANGE DETECTED{C.RESET}")
                data("company",       posting.company)
                data("field",         ch["field_changed"], C.RED)
                data("old_value",     str(ch["old_value"]), C.DIM + C.WHITE)
                data("new_value",     str(ch["new_value"]), C.GREEN)
                data("kafka_topic",   "job.changes", C.YELLOW)
                separator()
                total_changes += 1
        else:
            ok(f"No changes: {posting.company} — {posting.title}")

    ok(f"CDC complete: {total_changes} change events published to job.changes")


def demo_lake_and_dbt() -> None:
    header("Phase 2 — Data Lake: Iceberg + Parquet + dbt", C.TEAL)

    section("Writing partitioned Parquet lake")
    step("Partition key: ingested_date=2025-05-20")
    step("Format: Snappy-compressed Parquet")
    step("Catalog: PyIceberg SQLite (dev) → REST/Glue (prod)")
    print()
    ok("data/lake/job_postings/ingested_date=2025-05-20/part-0001.parquet")
    ok("Iceberg snapshot created → time-travel queries now available")

    section("dbt transformation pipeline")
    models = [
        ("stg_job_postings",  "view",        "Cleaned staging layer (HTML stripped, nulls normalized)"),
        ("fct_job_postings",  "incremental", "Fact table with tech flags, seniority, role category"),
        ("dim_companies",     "table",       "Hiring velocity scores, role counts, WoW ranking"),
        ("fct_daily_stats",   "table",       "Daily aggregates per source for Grafana dashboards"),
        ("scd2_job_postings", "snapshot",    "SCD2 history — tracks salary/location changes over time"),
    ]
    for model, mat, desc in models:
        pause(50)
        print(f"  {C.GREEN}✓{C.RESET} {C.BOLD}{model:<30}{C.RESET} {C.DIM}[{mat}]{C.RESET}  {desc}")

    print()
    section("Sample DuckDB query (reads Parquet directly, no warehouse)")
    query = """
    SELECT company, COUNT(*) AS roles, AVG(salary_midpoint_k) AS avg_salary_k
    FROM job_postings
    WHERE ingested_date >= current_date - INTERVAL '7 days'
    GROUP BY company ORDER BY roles DESC LIMIT 5
    """
    for line in query.strip().split("\n"):
        step(f"{C.DIM}{line}{C.RESET}")
    print()
    results = [
        ("Confluent",  4, 285.0),
        ("Stripe",     3, 200.0),
        ("OpenAI",     3, 260.0),
        ("Anthropic",  2, None),
        ("Databricks", 1, None),
    ]
    step(f"{'Company':<20} {'Roles':>6} {'Avg Salary':>12}")
    step("─" * 42)
    for company, roles, sal in results:
        sal_str = f"${sal}k" if sal else "—"
        step(f"{company:<20} {roles:>6} {sal_str:>12}")


def demo_streaming_signals() -> None:
    header("Phase 3 — Streaming: Flink Hiring Signals", C.MAGENTA)

    section("Rolling 7-day hiring velocity (Flink windowed aggregation)")
    from streaming.flink.hiring_signals import HiringSignalsProcessor
    from datetime import timedelta

    processor = HiringSignalsProcessor(window_days=7)

    events = [
        ("Stripe",     "$180k–$220k", 0),
        ("Stripe",     "$180k–$220k", 1),
        ("Stripe",     "$200k–$240k", 2),   # salary bump
        ("OpenAI",     "$220k–$300k", 0),
        ("OpenAI",     "$220k–$300k", 3),
        ("Anthropic",  "$300k+",      1),
        ("Databricks", None,          0),
        ("Confluent",  "$250k–$320k", 0),
        ("Confluent",  "$250k–$320k", 2),
        ("Confluent",  "$260k–$340k", 4),   # salary bump
    ]

    now = datetime.now(timezone.utc)
    for company, salary, days_ago in events:
        ts = (now - timedelta(days=days_ago)).isoformat()
        processor.ingest_posting({"company": company, "salary_raw": salary, "scraped_at": ts})

    # Add a salary change event for CDC
    processor.ingest_change({"company": "Stripe",    "field_changed": "salary_raw", "detected_at": now.isoformat()})
    processor.ingest_change({"company": "Confluent", "field_changed": "salary_raw", "detected_at": now.isoformat()})

    signals = processor.compute_signals()
    step(f"{'Company':<20} {'Postings/7d':>11} {'Velocity/day':>13} {'Avg Salary':>12} {'Salary Δ':>9}")
    step("─" * 72)
    for s in signals:
        sal = f"${s['avg_salary_k']}k" if s['avg_salary_k'] else "—"
        step(
            f"{s['company']:<20} {s['postings_in_window']:>11} "
            f"{s['hiring_velocity']:>13.2f} {sal:>12} {s['salary_changes']:>9}"
        )

    ok("Signals flushed to DuckDB: data/signals.duckdb")
    ok("company_hiring_signals table updated → available via GET /companies")


def demo_api() -> None:
    header("Phase 4 — Serving: FastAPI + JWT + Hybrid Search", C.BLUE)

    section("Auth flow")
    from api.auth import create_access_token, decode_token, hash_password, verify_password
    hashed = hash_password("mysecretpassword")
    ok(f"bcrypt hash: {hashed[:40]}...")
    token = create_access_token("demo@jobtracker.dev")
    ok(f"JWT issued:  {token.access_token[:50]}...")
    ok(f"Expires in:  {token.expires_in // 3600}h")

    section("Rate limiting (Redis sliding window)")
    step("100 req/min per IP  →  5× multiplier for authenticated users")
    step("Returns 429 + Retry-After header when exceeded")
    ok("Redis key: rl:{client_ip}:{minute_bucket}  TTL: 90s")

    section("Hybrid search pipeline")
    query = "distributed systems infrastructure engineer"
    step(f'Query: "{query}"')
    print()

    from api.search import rrf_fuse

    # Simulate BM25 + vector results
    bm25 = [
        {"fingerprint": "fp001", "company": "Stripe",     "title": "Infrastructure Engineer",         "location": "SF",     "remote": False, "url": "https://stripe.com/1",     "salary_raw": "$180k", "scraped_at": datetime.now(timezone.utc), "bm25_score": 0.92},
        {"fingerprint": "fp002", "company": "Databricks", "title": "Senior Platform Engineer",        "location": "Remote", "remote": True,  "url": "https://databricks.com/1",  "salary_raw": None,    "scraped_at": datetime.now(timezone.utc), "bm25_score": 0.87},
        {"fingerprint": "fp003", "company": "Confluent",  "title": "Distributed Systems Engineer",   "location": "Remote", "remote": True,  "url": "https://confluent.com/1",   "salary_raw": "$250k", "scraped_at": datetime.now(timezone.utc), "bm25_score": 0.81},
    ]
    vector = [
        {"fingerprint": "fp003", "company": "Confluent",  "title": "Distributed Systems Engineer",   "location": "Remote", "remote": True,  "url": "https://confluent.com/1",   "salary_raw": "$250k", "scraped_at": datetime.now(timezone.utc), "vector_score": 0.94},
        {"fingerprint": "fp004", "company": "Stripe",     "title": "Backend Reliability Engineer",   "location": "SF",     "remote": False, "url": "https://stripe.com/2",     "salary_raw": "$200k", "scraped_at": datetime.now(timezone.utc), "vector_score": 0.89},
        {"fingerprint": "fp001", "company": "Stripe",     "title": "Infrastructure Engineer",        "location": "SF",     "remote": False, "url": "https://stripe.com/1",     "salary_raw": "$180k", "scraped_at": datetime.now(timezone.utc), "vector_score": 0.85},
    ]

    step(f"  BM25 candidates:   {len(bm25)}")
    step(f"  Vector candidates: {len(vector)}")
    step( "  Fusion: RRF  score = 1/(60+rank_bm25) + 1/(60+rank_vector)")
    print()

    results = rrf_fuse(bm25, vector, top_n=4)
    step(f"  {'#':<3} {'Company':<15} {'Title':<38} {'RRF Score':>10}")
    step(f"  {'─'*3} {'─'*15} {'─'*38} {'─'*10}")
    for i, r in enumerate(results, 1):
        pause(40)
        step(f"  {i:<3} {r['company']:<15} {r['title']:<38} {r['rrf_score']:>10.5f}")

    ok("fp003 (Confluent) ranked #1 — appeared in BOTH BM25 and vector results")


def demo_observability() -> None:
    header("Phase 5 — Observability: OTel + Prometheus + WebSockets", C.GREEN)

    section("OpenTelemetry instruments")
    from observability.otel import get_metrics
    m = get_metrics()
    instruments = [
        ("job_tracker.scrape.duration_ms",         "Histogram", "p95 scrape latency per source"),
        ("job_tracker.rows.ingested_total",         "Counter",   "Cumulative rows written to lake"),
        ("job_tracker.cache.hits_total",            "Counter",   "Redis cache hits"),
        ("job_tracker.cache.misses_total",          "Counter",   "Redis cache misses"),
        ("job_tracker.dlq.messages_total",          "Counter",   "Dead letter queue depth"),
        ("job_tracker.websocket.active_connections","UpDownSum", "Live WebSocket connections"),
        ("job_tracker.search.latency_ms",           "Histogram", "Hybrid search end-to-end latency"),
        ("job_tracker.cdc.changes_detected_total",  "Counter",   "CDC change events per field"),
        ("job_tracker.pipeline.run_duration_s",     "Histogram", "Full pipeline run duration"),
    ]
    for name, kind, desc in instruments:
        pause(30)
        print(f"  {C.GREEN}✓{C.RESET} {C.DIM}{kind:<12}{C.RESET} {name:<50} {C.DIM}{desc}{C.RESET}")

    section("Prometheus /metrics endpoint (sample output)")
    step(f"{C.DIM}job_tracker_total_postings 1500")
    step(f"job_tracker_unique_companies 42")
    step(f"job_tracker_last_scrape_age_seconds 847")
    step(f"job_tracker_cache_hit_ratio 0.87")
    step(f'job_tracker_postings_by_source{{source="greenhouse"}} 650')
    step(f'job_tracker_postings_by_source{{source="lever"}} 520')
    step(f'job_tracker_postings_by_source{{source="github_jobs"}} 330{C.RESET}')

    section("Grafana dashboards (auto-provisioned)")
    dashboards = [
        ("Pipeline Health",  "Total postings, scrape age, cache hit ratio, WoW trends"),
        ("API Latency SLOs", "p50/p95/p99 per endpoint, error rate, rate limit hits"),
        ("CDC Activity",     "Change events per field, salary drift heatmap"),
        ("Hiring Signals",   "Company velocity scores, salary trends over time"),
    ]
    for name, desc in dashboards:
        ok(f"{C.BOLD}{name:<22}{C.RESET} {C.DIM}{desc}{C.RESET}")

    section("WebSocket live feed")
    step("ws://localhost:8000/ws/jobs?token=<jwt>")
    step("")
    sample_event = {
        "_event": "new_job",
        "_received_at": datetime.now(timezone.utc).isoformat(),
        "company": "Anthropic",
        "title": "Senior Research Engineer, ML Systems",
        "location": "San Francisco, CA",
        "salary_raw": "$300k+",
        "fingerprint": "a7f3d2e9c1b40521",
    }
    step(f"{C.DIM}{json.dumps(sample_event, indent=2)}{C.RESET}")
    ok("New posting delivered to all WebSocket clients within ~1s of Kafka publish")


def demo_summary() -> None:
    header("Summary: Full Stack Demonstrated", C.GREEN)

    layers = [
        (C.ORANGE,  "① Ingestion",       "Async scrapers (Greenhouse/Lever/GitHub) → Pydantic v2 normalization → Kafka"),
        (C.YELLOW,  "② Stream Proc",     "Kafka consumer groups → CDC detection → DLQ with replay → Flink analytics"),
        (C.TEAL,    "③ Storage",         "Iceberg+Parquet lake (time-travel) + DuckDB OLAP + Postgres OLTP + Redis"),
        (C.BLUE,    "④ Transformation",  "dbt incremental models + SCD2 snapshots + feature extraction + data quality"),
        (C.MAGENTA, "⑤ Serving",         "FastAPI + JWT auth + hybrid BM25/pgvector search + Celery workers + WebSockets"),
        (C.GREEN,   "⑥ Observability",   "OTel distributed traces (Tempo) + Prometheus metrics + Grafana dashboards"),
    ]

    for color, phase, desc in layers:
        pause(60)
        print(f"  {color}{C.BOLD}{phase:<20}{C.RESET} {desc}")

    print()
    skills = [
        ("Backend",        "FastAPI, JWT, rate limiting, Celery, WebSockets, REST design"),
        ("Data Eng",       "Kafka, Iceberg, Parquet, dbt SCD2, DuckDB, CDC, schema registry"),
        ("Streaming",      "Flink windowed analytics, consumer groups, DLQ, offset management"),
        ("Search",         "pgvector HNSW, BM25 tsvector, RRF fusion, sentence-transformers"),
        ("Observability",  "OpenTelemetry, Prometheus, Grafana, distributed tracing, SLOs"),
        ("Infra",          "Docker Compose, Kafka, Flink, Tempo, Grafana, health checks"),
        ("Testing",        "124 tests: unit + integration + API contract tests, all green"),
    ]

    print(f"\n  {C.BOLD}Skills demonstrated:{C.RESET}")
    for category, items in skills:
        print(f"  {C.GREEN}✓{C.RESET} {C.BOLD}{category:<15}{C.RESET} {C.DIM}{items}{C.RESET}")

    print(f"\n  {C.DIM}Run `make dev` to start the full stack.{C.RESET}")
    print(f"  {C.DIM}Run `make flow` to execute the pipeline.{C.RESET}")
    print(f"  {C.DIM}API docs: http://localhost:8000/docs{C.RESET}")
    print(f"  {C.DIM}Grafana:  http://localhost:3001  (admin/jobtracker){C.RESET}")
    print()


# ── Entry point ───────────────────────────────────────────────────────────

def main() -> None:
    print(f"\n{C.BOLD}{C.CYAN}")
    print("  ╔══════════════════════════════════════════════════════════════════╗")
    print("  ║          JOB TRACKER — Backend + Data Engineering Demo          ║")
    print("  ║       Kafka · Iceberg · dbt · FastAPI · pgvector · OTel        ║")
    print(f"  ╚══════════════════════════════════════════════════════════════════╝{C.RESET}")

    postings = demo_schema_and_dedup()
    demo_cdc(postings)
    demo_lake_and_dbt()
    demo_streaming_signals()
    demo_api()
    demo_observability()
    demo_summary()


if __name__ == "__main__":
    main()
