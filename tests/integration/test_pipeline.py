"""
tests/integration/test_pipeline.py

Integration tests: full pipeline paths with mocked external services
(Kafka, Postgres, Redis). Tests the wiring between components, not just
individual units.

These run in CI without Docker — all I/O is mocked.
For true end-to-end tests with live infra, use: make test-e2e
"""

from __future__ import annotations

import asyncio
import json
import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

from ingestion.schemas.job_posting import JobPosting, JobSource


# ── Fixtures ───────────────────────────────────────────────────────────────

def make_posting(**kwargs) -> JobPosting:
    defaults = dict(
        source=JobSource.GREENHOUSE,
        company="Stripe",
        title="Senior Backend Engineer",
        url="https://stripe.com/jobs/1",
    )
    defaults.update(kwargs)
    return JobPosting(**defaults)


def make_postings(n: int = 5) -> list[JobPosting]:
    sources = [JobSource.GREENHOUSE, JobSource.LEVER, JobSource.GITHUB_JOBS]
    companies = ["Stripe", "OpenAI", "Anthropic", "Databricks", "Confluent"]
    return [
        make_posting(
            source=sources[i % len(sources)],
            company=companies[i % len(companies)],
            title=f"Engineer {i}",
            url=f"https://example.com/jobs/{i}",
            salary_raw="$150k–$200k" if i % 2 == 0 else None,
        )
        for i in range(n)
    ]


# ── Scraper integration ────────────────────────────────────────────────────

class TestScraperNormalization:
    """All scrapers must produce valid JobPosting objects."""

    def test_greenhouse_raw_parsing(self):
        from ingestion.scrapers.greenhouse import GreenhouseScraper
        scraper = GreenhouseScraper()
        raw = {
            "id": 12345,
            "title": "  Senior Data Engineer  ",
            "absolute_url": "https://boards.greenhouse.io/stripe/jobs/12345?gh_jid=abc",
            "offices": [{"name": "San Francisco, CA"}],
            "updated_at": "2025-05-20T12:00:00Z",
            "company": {"name": "Stripe"},
            "departments": [{"name": "Engineering"}],
            "content": "<p>Build data pipelines at scale.</p>",
        }
        posting = scraper._parse("stripe", raw)
        assert posting is not None
        assert posting.company == "Stripe"
        assert posting.title == "Senior Data Engineer"
        assert posting.location == "San Francisco, CA"
        assert len(posting.fingerprint) == 16
        # URL query params stripped
        assert "gh_jid" not in posting.url

    def test_lever_raw_parsing(self):
        from ingestion.scrapers.lever import LeverScraper
        scraper = LeverScraper()
        raw = {
            "id": "lever-abc-123",
            "text": "Staff ML Engineer",
            "hostedUrl": "https://jobs.lever.co/openai/abc123",
            "categories": {"location": "Remote", "team": "Research", "commitment": "Full-time"},
            "createdAt": 1716216000000,
            "descriptionPlain": "Work on frontier models.",
            "salaryRange": {"min": 200000, "max": 280000, "currency": "USD"},
        }
        posting = scraper._parse("openai", raw)
        assert posting is not None
        assert posting.title == "Staff ML Engineer"
        assert posting.remote is True
        assert posting.salary_raw == "USD 200000–280000"
        assert posting.posted_at is not None

    def test_github_jobs_raw_parsing(self):
        from ingestion.scrapers.github_jobs import GitHubJobsScraper
        scraper = GitHubJobsScraper()
        raw = {
            "company_name": "Databricks",
            "title": "Software Engineer, Data Platform",
            "url": "https://databricks.com/jobs/123",
            "locations": ["Seattle, WA", "Remote"],
            "active": True,
            "date_updated": 1716216000,
        }
        posting = scraper._parse(raw, "New Grad 2025")
        assert posting is not None
        assert posting.company == "Databricks"
        assert posting.location == "Seattle, WA"

    def test_inactive_github_jobs_skipped(self):
        from ingestion.scrapers.github_jobs import GitHubJobsScraper
        scraper = GitHubJobsScraper()
        raw = {
            "company_name": "Acme",
            "title": "Engineer",
            "url": "https://acme.com/1",
            "active": False,
        }
        assert scraper._parse(raw, "feed") is None

    def test_scraper_handles_missing_fields_gracefully(self):
        from ingestion.scrapers.greenhouse import GreenhouseScraper
        scraper = GreenhouseScraper()
        # Missing required fields — should return None, not raise
        result = scraper._parse("badco", {})
        assert result is None


# ── Dedup integration ─────────────────────────────────────────────────────

class TestDedupLogic:
    def test_same_posting_same_fingerprint_across_runs(self):
        """Fingerprint is stable — same job scraped twice == same fingerprint."""
        p1 = make_posting(url="https://stripe.com/jobs/1?utm_source=linkedin")
        p2 = make_posting(url="https://stripe.com/jobs/1?utm_source=indeed")
        assert p1.fingerprint == p2.fingerprint

    def test_different_companies_different_fingerprints(self):
        postings = [make_posting(company=c) for c in ["Stripe", "OpenAI", "Anthropic"]]
        fingerprints = [p.fingerprint for p in postings]
        assert len(set(fingerprints)) == 3

    def test_all_postings_have_unique_fingerprints(self):
        postings = make_postings(20)
        fps = [p.fingerprint for p in postings]
        assert len(fps) == len(set(fps))


# ── CDC integration ────────────────────────────────────────────────────────

class TestCDCIntegration:
    def test_full_change_detection_cycle(self):
        """Simulate a posting changing salary between scrape runs."""
        from streaming.cdc import detect_changes

        # State stored in DB after first scrape
        db_state = {
            "fingerprint": "abc1234567890123",
            "title": "Senior Backend Engineer",
            "location": "San Francisco, CA",
            "remote": False,
            "url": "https://stripe.com/jobs/1",
            "salary_raw": "$150k–$200k",
        }

        # New scrape: salary increased
        new_posting = make_posting(
            title="Senior Backend Engineer",
            location="San Francisco, CA",
            remote=False,
            salary_raw="$180k–$230k",  # bumped
        )

        changes = detect_changes(db_state, new_posting)
        assert len(changes) == 1
        assert changes[0]["field_changed"] == "salary_raw"
        assert changes[0]["old_value"] == "$150k–$200k"
        assert changes[0]["new_value"] == "$180k–$230k"

    def test_no_false_positives_on_stable_postings(self):
        from streaming.cdc import detect_changes
        posting = make_posting(location="Remote", salary_raw="$160k")
        db_state = {
            "fingerprint": posting.fingerprint,
            "title": posting.title,
            "location": "Remote",
            "remote": True,
            "url": posting.url,
            "salary_raw": "$160k",
        }
        changes = detect_changes(db_state, posting)
        assert changes == []

    def test_multiple_simultaneous_changes(self):
        from streaming.cdc import detect_changes
        db_state = {
            "fingerprint": "xyz",
            "title": "Backend Engineer",
            "location": "New York",
            "remote": False,
            "url": "https://example.com/1",
            "salary_raw": None,
        }
        new_posting = make_posting(
            title="Senior Backend Engineer",  # promoted
            location="Remote",               # went remote
            remote=True,
            salary_raw="$200k",              # salary added
        )
        changes = detect_changes(db_state, new_posting)
        fields_changed = {c["field_changed"] for c in changes}
        assert "title" in fields_changed
        assert "location" in fields_changed
        assert "remote" in fields_changed
        assert "salary_raw" in fields_changed


# ── Feature extraction integration ────────────────────────────────────────

class TestFeatureExtractionIntegration:
    def test_senior_backend_python_kafka(self):
        from ingestion.features import extract_features
        f = extract_features(
            title="Senior Backend Engineer",
            description="Build distributed systems with Python, Kafka, and Kubernetes.",
            salary_raw="$180k–$230k",
        )
        assert f.seniority == "senior"
        assert f.role_category == "backend"
        assert "python" in f.tech_stack
        assert "kafka" in f.tech_stack
        assert "kubernetes" in f.tech_stack
        assert f.salary.min_k == 180.0
        assert f.salary.max_k == 230.0
        assert f.salary.midpoint_k == 205.0

    def test_intern_data_engineering(self):
        from ingestion.features import extract_features
        f = extract_features(
            title="Data Engineering Intern",
            description="Work with dbt, Spark, and Airflow on our data platform.",
        )
        assert f.seniority == "intern"
        assert f.role_category == "data"
        assert "dbt" in f.tech_stack
        assert "spark" in f.tech_stack

    def test_ml_role_detection(self):
        from ingestion.features import extract_features
        f = extract_features(
            title="Staff Machine Learning Engineer",
            description="Train and deploy LLMs using PyTorch at scale.",
        )
        assert f.seniority == "staff"
        assert f.role_category == "ml"
        assert "pytorch" in f.tech_stack
        assert "llm" in f.tech_stack

    def test_salary_eur(self):
        from ingestion.features import extract_features
        f = extract_features(title="Engineer", salary_raw="EUR 80k–120k")
        assert f.salary.currency == "EUR"
        assert f.salary.min_k == 80.0
        assert f.salary.max_k == 120.0

    def test_empty_inputs_dont_crash(self):
        from ingestion.features import extract_features
        f = extract_features(title="", description=None, salary_raw=None)
        assert f.seniority is not None
        assert f.role_category is not None
        assert isinstance(f.tech_stack, list)

    def test_to_dict_is_serializable(self):
        from ingestion.features import extract_features
        import json
        f = extract_features(title="Senior Python Engineer", salary_raw="$150k")
        d = f.to_dict()
        json.dumps(d)  # should not raise


# ── Kafka payload integration ──────────────────────────────────────────────

class TestKafkaPayloadIntegration:
    def test_posting_survives_kafka_roundtrip(self):
        """Serialize to Kafka payload and deserialize back."""
        from ingestion.schemas.job_posting import JobPosting, JobSource
        original = make_posting(
            salary_raw="$180k–$220k",
            location="San Francisco",
            description="Build infra.",
        )
        # Serialize
        payload = json.dumps(original.to_kafka_payload()).encode()
        # Deserialize
        data = json.loads(payload.decode())
        assert data["fingerprint"] == original.fingerprint
        assert data["company"] == original.company
        assert data["source"] == "greenhouse"

    def test_db_row_has_all_required_columns(self):
        posting = make_posting()
        row = posting.to_db_row()
        required = ["fingerprint", "source", "company", "title", "url", "scraped_at"]
        for col in required:
            assert col in row, f"Missing column: {col}"

    def test_all_sources_produce_valid_payloads(self):
        for source in JobSource:
            p = make_posting(source=source, url=f"https://example.com/{source.value}")
            payload = p.to_kafka_payload()
            assert payload["source"] == source.value
            assert len(payload["fingerprint"]) == 16
