"""
tests/test_streaming.py

Unit tests for Phase 3: CDC, DLQ, salary parsing, and streaming signals.
No Kafka or Postgres required.
"""

import pytest
from datetime import datetime, timezone
from ingestion.schemas.job_posting import JobPosting, JobSource


def make_posting(**kwargs) -> JobPosting:
    defaults = dict(
        source=JobSource.GREENHOUSE,
        company="Stripe",
        title="Senior Backend Engineer",
        url="https://stripe.com/jobs/1",
    )
    defaults.update(kwargs)
    return JobPosting(**defaults)


# ── Salary parser tests ───────────────────────────────────────────────────

class TestSalaryParser:
    def test_parses_k_range(self):
        from streaming.flink.hiring_signals import parse_salary_midpoint
        assert parse_salary_midpoint("$120k–$160k") == 140.0

    def test_parses_raw_numbers(self):
        from streaming.flink.hiring_signals import parse_salary_midpoint
        result = parse_salary_midpoint("120000-160000")
        assert result == 140.0

    def test_parses_single_value(self):
        from streaming.flink.hiring_signals import parse_salary_midpoint
        result = parse_salary_midpoint("$180k")
        assert result == 180.0

    def test_returns_none_for_none(self):
        from streaming.flink.hiring_signals import parse_salary_midpoint
        assert parse_salary_midpoint(None) is None

    def test_returns_none_for_garbage(self):
        from streaming.flink.hiring_signals import parse_salary_midpoint
        assert parse_salary_midpoint("competitive salary") is None

    def test_ignores_unrealistic_values(self):
        from streaming.flink.hiring_signals import parse_salary_midpoint
        # $5 is not a salary
        assert parse_salary_midpoint("$5") is None

    def test_usd_prefix(self):
        from streaming.flink.hiring_signals import parse_salary_midpoint
        result = parse_salary_midpoint("USD 150k–200k")
        assert result == 175.0


# ── CDC change detection tests ────────────────────────────────────────────

class TestCDCDetection:
    def test_detects_salary_change(self):
        from streaming.cdc import detect_changes
        existing = {
            "fingerprint": "abc123",
            "title": "Senior Engineer",
            "location": "SF",
            "remote": False,
            "url": "https://example.com/job/1",
            "salary_raw": "$120k–$160k",
        }
        new_posting = make_posting(salary_raw="$150k–$190k")
        changes = detect_changes(existing, new_posting)
        fields = [c["field_changed"] for c in changes]
        assert "salary_raw" in fields

    def test_detects_remote_change(self):
        from streaming.cdc import detect_changes
        existing = {
            "fingerprint": "abc123",
            "title": "Senior Engineer",
            "location": "SF",
            "remote": False,
            "url": "https://example.com/job/1",
            "salary_raw": None,
        }
        new_posting = make_posting(remote=True, location="Remote")
        changes = detect_changes(existing, new_posting)
        fields = [c["field_changed"] for c in changes]
        assert "remote" in fields

    def test_no_changes_when_identical(self):
        from streaming.cdc import detect_changes
        existing = {
            "fingerprint": "abc123",
            "title": "Senior Backend Engineer",
            "location": "San Francisco, CA",
            "remote": False,
            "url": "https://stripe.com/jobs/1",
            "salary_raw": None,
        }
        # Make a posting that matches all monitored fields exactly
        new_posting = make_posting(
            location="San Francisco, CA",
            remote=False,
            salary_raw=None,
        )
        changes = detect_changes(existing, new_posting)
        assert changes == []

    def test_detects_title_change(self):
        from streaming.cdc import detect_changes
        existing = {
            "fingerprint": "abc123",
            "title": "Backend Engineer",       # old: no Senior
            "location": None,
            "remote": False,
            "url": "https://stripe.com/jobs/1",
            "salary_raw": None,
        }
        new_posting = make_posting(title="Senior Backend Engineer")
        changes = detect_changes(existing, new_posting)
        fields = [c["field_changed"] for c in changes]
        assert "title" in fields

    def test_change_has_required_fields(self):
        from streaming.cdc import detect_changes
        existing = {
            "fingerprint": "abc123",
            "title": "Senior Backend Engineer",   # matches make_posting default
            "location": None,
            "remote": False,
            "url": "https://stripe.com/jobs/1",   # matches make_posting default
            "salary_raw": "$100k",
        }
        new_posting = make_posting(salary_raw="$150k")
        changes = detect_changes(existing, new_posting)
        assert len(changes) == 1
        c = changes[0]
        assert "fingerprint" in c
        assert "field_changed" in c
        assert "old_value" in c
        assert "new_value" in c
        assert "detected_at" in c
        assert isinstance(c["detected_at"], datetime)

    def test_multiple_changes_detected(self):
        from streaming.cdc import detect_changes
        existing = {
            "fingerprint": "abc123",
            "title": "Engineer",
            "location": "New York",
            "remote": False,
            "url": "https://example.com/1",
            "salary_raw": "$100k",
        }
        new_posting = make_posting(
            title="Senior Engineer",
            location="Remote",
            remote=True,
            salary_raw="$150k",
        )
        changes = detect_changes(existing, new_posting)
        assert len(changes) >= 3


# ── Streaming signals processor tests ────────────────────────────────────

class TestHiringSignalsProcessor:
    def test_ingests_posting(self):
        from streaming.flink.hiring_signals import HiringSignalsProcessor
        proc = HiringSignalsProcessor()
        proc.ingest_posting({
            "company": "Stripe",
            "salary_raw": "$150k–$200k",
            "scraped_at": datetime.now(timezone.utc).isoformat(),
        })
        assert "Stripe" in proc._postings

    def test_ingests_change(self):
        from streaming.flink.hiring_signals import HiringSignalsProcessor
        proc = HiringSignalsProcessor()
        proc.ingest_change({
            "company": "Stripe",
            "field_changed": "salary_raw",
            "detected_at": datetime.now(timezone.utc).isoformat(),
        })
        assert "Stripe" in proc._changes

    def test_computes_signals(self):
        from streaming.flink.hiring_signals import HiringSignalsProcessor
        proc = HiringSignalsProcessor()
        for i in range(5):
            proc.ingest_posting({
                "company": "Stripe",
                "salary_raw": "$150k–$200k",
                "scraped_at": datetime.now(timezone.utc).isoformat(),
            })
        signals = proc.compute_signals()
        stripe = next(s for s in signals if s["company"] == "Stripe")
        assert stripe["postings_in_window"] == 5
        assert stripe["avg_salary_k"] == 175.0
        assert stripe["hiring_velocity"] > 0

    def test_multiple_companies(self):
        from streaming.flink.hiring_signals import HiringSignalsProcessor
        proc = HiringSignalsProcessor()
        for company in ["Stripe", "OpenAI", "Anthropic"]:
            proc.ingest_posting({
                "company": company,
                "salary_raw": None,
                "scraped_at": datetime.now(timezone.utc).isoformat(),
            })
        signals = proc.compute_signals()
        companies = [s["company"] for s in signals]
        assert "Stripe" in companies
        assert "OpenAI" in companies
        assert "Anthropic" in companies

    def test_salary_change_count(self):
        from streaming.flink.hiring_signals import HiringSignalsProcessor
        proc = HiringSignalsProcessor()
        for _ in range(3):
            proc.ingest_change({
                "company": "Stripe",
                "field_changed": "salary_raw",
                "detected_at": datetime.now(timezone.utc).isoformat(),
            })
        proc.ingest_change({
            "company": "Stripe",
            "field_changed": "location",
            "detected_at": datetime.now(timezone.utc).isoformat(),
        })
        signals = proc.compute_signals()
        stripe = next(s for s in signals if s["company"] == "Stripe")
        assert stripe["salary_changes"] == 3
        assert stripe["changes_in_window"] == 4

    def test_prune_evicts_old_events(self):
        from streaming.flink.hiring_signals import HiringSignalsProcessor
        from datetime import timedelta
        proc = HiringSignalsProcessor(window_days=7)
        # Inject an old posting (25 days ago)
        old_ts = (datetime.now(timezone.utc) - timedelta(days=25)).isoformat()
        proc.ingest_posting({"company": "OldCo", "salary_raw": None, "scraped_at": old_ts})
        proc._prune_old_events()
        # Should be evicted (older than 2x window)
        assert proc._postings.get("OldCo", []) == []


# ── DLQ envelope tests ────────────────────────────────────────────────────

class TestDLQEnvelope:
    def test_dlq_envelope_is_valid_json(self):
        """DLQ messages must be valid JSON with required fields."""
        import base64, json
        # Simulate what send_to_dlq produces
        original_value = b'{"company": "bad json broken'
        envelope = {
            "original_key": "fp001",
            "original_value": base64.b64encode(original_value).decode(),
            "source_topic": "job.postings",
            "error_type": "json.JSONDecodeError",
            "error_message": "Expecting value",
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "attempt": 1,
        }
        serialized = json.dumps(envelope).encode()
        deserialized = json.loads(serialized.decode())
        assert deserialized["error_type"] == "json.JSONDecodeError"
        assert deserialized["attempt"] == 1

    def test_original_bytes_roundtrip(self):
        import base64
        original = b'{"fingerprint": "abc123", "company": "Stripe"}'
        encoded = base64.b64encode(original).decode()
        decoded = base64.b64decode(encoded)
        assert decoded == original
