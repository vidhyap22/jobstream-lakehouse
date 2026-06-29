"""
conftest.py

Shared pytest fixtures available to all test modules.
"""

from __future__ import annotations

import pytest
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

from ingestion.schemas.job_posting import JobPosting, JobSource


# ── Common fixtures ────────────────────────────────────────────────────────

@pytest.fixture
def sample_posting() -> JobPosting:
    return JobPosting(
        source=JobSource.GREENHOUSE,
        company="Stripe",
        title="Senior Backend Engineer",
        url="https://stripe.com/jobs/123",
        location="San Francisco, CA",
        salary_raw="$180k–$220k",
        description="Build payments infrastructure at scale with Python and Kafka.",
    )


@pytest.fixture
def sample_postings() -> list[JobPosting]:
    sources = [JobSource.GREENHOUSE, JobSource.LEVER, JobSource.GITHUB_JOBS]
    companies = ["Stripe", "OpenAI", "Anthropic", "Databricks", "Confluent"]
    return [
        JobPosting(
            source=sources[i % len(sources)],
            company=companies[i % len(companies)],
            title=f"Engineer Level {i}",
            url=f"https://example.com/jobs/{i}",
            salary_raw="$150k–$200k" if i % 2 == 0 else None,
        )
        for i in range(10)
    ]


@pytest.fixture
def auth_token() -> str:
    from api.auth import create_access_token
    return create_access_token("test@example.com").access_token


@pytest.fixture
def auth_headers(auth_token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {auth_token}"}


@pytest.fixture
def mock_redis():
    """Mocked Redis client — no live Redis needed."""
    redis = AsyncMock()
    redis.incr.return_value = 1
    redis.expire.return_value = True
    redis.get.return_value = None
    redis.set.return_value = True
    redis.keys.return_value = []
    redis.delete.return_value = 0
    redis.ping.return_value = True
    return redis


@pytest.fixture
def api_client(mock_redis):
    """FastAPI TestClient with Redis mocked."""
    import api.middleware.rate_limit as rl_module
    with patch.object(rl_module, "get_redis", return_value=mock_redis):
        from fastapi.testclient import TestClient
        from api.main import app
        with TestClient(app, raise_server_exceptions=False) as client:
            yield client
