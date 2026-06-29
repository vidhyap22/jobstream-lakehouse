"""
tests/test_schema.py

Unit tests for JobPosting schema — no network, no Kafka, no Postgres needed.
"""

import pytest
from ingestion.schemas.job_posting import JobPosting, JobSource


def make_posting(**kwargs) -> JobPosting:
    defaults = dict(
        source=JobSource.GREENHOUSE,
        company="Acme Corp",
        title="Senior Backend Engineer",
        url="https://jobs.acme.com/123",
    )
    defaults.update(kwargs)
    return JobPosting(**defaults)


class TestFingerprint:
    def test_same_inputs_same_fingerprint(self):
        a = make_posting()
        b = make_posting()
        assert a.fingerprint == b.fingerprint

    def test_different_company_different_fingerprint(self):
        a = make_posting(company="Acme")
        b = make_posting(company="Globex")
        assert a.fingerprint != b.fingerprint

    def test_fingerprint_is_16_chars(self):
        p = make_posting()
        assert len(p.fingerprint) == 16

    def test_url_does_not_affect_fingerprint(self):
        """Different apply URLs for same job → same fingerprint."""
        a = make_posting(url="https://jobs.acme.com/123?gh_jid=abc")
        b = make_posting(url="https://jobs.acme.com/123?gh_jid=xyz")
        assert a.fingerprint == b.fingerprint

    def test_case_insensitive(self):
        a = make_posting(company="Stripe", title="Engineer")
        b = make_posting(company="stripe", title="ENGINEER")
        assert a.fingerprint == b.fingerprint


class TestRemoteInference:
    def test_remote_location_sets_flag(self):
        p = make_posting(location="Remote")
        assert p.remote is True

    def test_remote_in_title_sets_flag(self):
        p = make_posting(title="Remote Senior Engineer")
        assert p.remote is True

    def test_non_remote_not_flagged(self):
        p = make_posting(location="San Francisco, CA")
        assert p.remote is False

    def test_explicit_remote_preserved(self):
        p = make_posting(remote=True, location="New York")
        assert p.remote is True


class TestLocationNormalization:
    def test_null_string_becomes_none(self):
        p = make_posting(location="null")
        assert p.location is None

    def test_na_becomes_none(self):
        p = make_posting(location="N/A")
        assert p.location is None

    def test_valid_location_preserved(self):
        p = make_posting(location="  New York, NY  ")
        assert p.location == "New York, NY"


class TestToDbRow:
    def test_db_row_has_required_keys(self):
        p = make_posting()
        row = p.to_db_row()
        for key in ("fingerprint", "source", "company", "title", "url", "scraped_at"):
            assert key in row

    def test_source_is_string_in_db_row(self):
        p = make_posting()
        assert isinstance(p.to_db_row()["source"], str)


class TestToKafkaPayload:
    def test_kafka_payload_is_serializable(self):
        import json
        p = make_posting()
        payload = p.to_kafka_payload()
        # Should not raise
        json.dumps(payload)

    def test_source_is_string(self):
        p = make_posting()
        assert isinstance(p.to_kafka_payload()["source"], str)
