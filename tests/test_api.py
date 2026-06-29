"""
tests/test_api.py

Unit + integration tests for Phase 4: auth, search, rate limiting.
Uses FastAPI TestClient — no live Postgres, Redis, or Celery needed.
"""

import pytest
from datetime import datetime, timezone, timedelta
from fastapi.testclient import TestClient
from unittest.mock import AsyncMock, MagicMock, patch


# ── Auth unit tests ───────────────────────────────────────────────────────

class TestJWT:
    def test_create_and_decode_token(self):
        from api.auth import create_access_token, decode_token
        token = create_access_token("test@example.com")
        payload = decode_token(token.access_token)
        assert payload.sub == "test@example.com"

    def test_token_has_expiry(self):
        from api.auth import create_access_token
        token = create_access_token("user@example.com")
        assert token.expires_in > 0
        assert token.token_type == "bearer"

    def test_invalid_token_raises_401(self):
        from api.auth import decode_token
        from fastapi import HTTPException
        with pytest.raises(HTTPException) as exc_info:
            decode_token("not.a.real.token")
        assert exc_info.value.status_code == 401

    def test_tampered_token_raises_401(self):
        from api.auth import create_access_token, decode_token
        from fastapi import HTTPException
        token = create_access_token("user@example.com")
        tampered = token.access_token + "x"
        with pytest.raises(HTTPException):
            decode_token(tampered)

    def test_expired_token_raises_401(self):
        from api.auth import decode_token
        from api.config import get_settings
        from fastapi import HTTPException
        from jose import jwt
        from datetime import datetime, timezone, timedelta
        settings = get_settings()
        expired_payload = {
            "sub": "user@example.com",
            "iat": (datetime.now(timezone.utc) - timedelta(hours=10)).timestamp(),
            "exp": (datetime.now(timezone.utc) - timedelta(hours=2)).timestamp(),
        }
        token = jwt.encode(expired_payload, settings.SECRET_KEY, algorithm=settings.ALGORITHM)
        with pytest.raises(HTTPException):
            decode_token(token)


class TestPasswordHashing:
    def test_hash_and_verify(self):
        from api.auth import hash_password, verify_password
        hashed = hash_password("mysecretpassword")
        assert verify_password("mysecretpassword", hashed)

    def test_wrong_password_fails(self):
        from api.auth import hash_password, verify_password
        hashed = hash_password("correct")
        assert not verify_password("wrong", hashed)

    def test_hash_is_not_plaintext(self):
        from api.auth import hash_password
        hashed = hash_password("password123")
        assert "password123" not in hashed
        assert hashed.startswith("$2b$")


# ── Search / RRF unit tests ───────────────────────────────────────────────

class TestRRFFusion:
    def _make_results(self, fingerprints: list[str], score_key: str = "bm25_score") -> list[dict]:
        return [
            {
                "fingerprint": fp,
                "company": "Co",
                "title": f"Job {fp}",
                "location": None,
                "remote": False,
                "url": f"https://example.com/{fp}",
                "salary_raw": None,
                "scraped_at": datetime.now(timezone.utc),
                score_key: float(i),
            }
            for i, fp in enumerate(fingerprints)
        ]

    def test_rrf_combines_both_rankings(self):
        from api.search import rrf_fuse
        bm25 = self._make_results(["a", "b", "c"])
        vec  = self._make_results(["b", "c", "a"])
        results = rrf_fuse(bm25, vec, top_n=3)
        fps = [r["fingerprint"] for r in results]
        # b and c appear in both lists so should rank higher
        assert "b" in fps
        assert "c" in fps

    def test_rrf_returns_at_most_top_n(self):
        from api.search import rrf_fuse
        bm25 = self._make_results([str(i) for i in range(20)])
        vec  = self._make_results([str(i) for i in range(20, 40)])
        results = rrf_fuse(bm25, vec, top_n=10)
        assert len(results) <= 10

    def test_rrf_has_score_field(self):
        from api.search import rrf_fuse
        bm25 = self._make_results(["x"])
        vec  = self._make_results(["x"])
        results = rrf_fuse(bm25, vec)
        assert "rrf_score" in results[0]
        assert results[0]["rrf_score"] > 0

    def test_rrf_deduplicates(self):
        from api.search import rrf_fuse
        shared = self._make_results(["fp1", "fp2"])
        results = rrf_fuse(shared, shared, top_n=10)
        fps = [r["fingerprint"] for r in results]
        assert len(fps) == len(set(fps))

    def test_bm25_only_fallback(self):
        from api.search import rrf_fuse
        bm25 = self._make_results(["a", "b"])
        results = rrf_fuse(bm25, [], top_n=5)
        assert len(results) == 2


class TestSalaryParser:
    @pytest.mark.parametrize("raw,expected", [
        ("$120k–$160k", 140.0),
        ("$180k", 180.0),
        ("120000-160000", 140.0),
        ("USD 150k–200k", 175.0),
        ("competitive", None),
        (None, None),
        ("$5", None),              # too small
    ])
    def test_salary_parse(self, raw, expected):
        from streaming.flink.hiring_signals import parse_salary_midpoint
        assert parse_salary_midpoint(raw) == expected


# ── API route tests (TestClient, no live infra) ───────────────────────────

@pytest.fixture
def client():
    """TestClient with mocked Redis (no live Redis needed)."""
    import api.middleware.rate_limit as rl_module   # ensure module is imported before patching

    mock_redis = AsyncMock()
    mock_redis.incr.return_value = 1
    mock_redis.expire.return_value = True
    mock_redis.get.return_value = None
    mock_redis.set.return_value = True
    mock_redis.keys.return_value = []

    with patch.object(rl_module, "get_redis", return_value=mock_redis):
        from api.main import app
        with TestClient(app, raise_server_exceptions=False) as c:
            yield c


@pytest.fixture
def auth_headers():
    """Generate a valid JWT for test requests."""
    from api.auth import create_access_token
    token = create_access_token("test@example.com")
    return {"Authorization": f"Bearer {token.access_token}"}


class TestHealthEndpoint:
    def test_health_returns_200(self, client):
        # health check hits DB — mock it
        with patch("asyncpg.create_pool", new_callable=AsyncMock) as mock_pool:
            mock_conn = AsyncMock()
            mock_conn.fetchval.return_value = 1
            mock_conn.__aenter__ = AsyncMock(return_value=mock_conn)
            mock_conn.__aexit__ = AsyncMock(return_value=None)
            mock_pool.return_value.fetchval = AsyncMock(return_value=1)
            mock_pool.return_value.close = AsyncMock()

            resp = client.get("/health")
        assert resp.status_code == 200
        assert "status" in resp.json()

    def test_root_returns_api_info(self, client):
        resp = client.get("/")
        assert resp.status_code == 200
        assert resp.json()["name"] == "Job Tracker API"


class TestAuthRoutes:
    def test_unauthenticated_request_returns_401(self, client):
        resp = client.get("/jobs")
        assert resp.status_code == 401

    def test_invalid_bearer_returns_401(self, client):
        resp = client.get("/jobs", headers={"Authorization": "Bearer badtoken"})
        assert resp.status_code == 401

    def test_valid_token_passes_auth(self, client, auth_headers):
        # /jobs will hit DuckDB — just check auth passes (404 if no lake = ok)
        with patch("api.routes.jobs._query_jobs", return_value=([], 0)):
            resp = client.get("/jobs", headers=auth_headers)
        assert resp.status_code == 200


class TestJobsRoutes:
    def test_list_jobs_returns_paginated(self, client, auth_headers):
        mock_row = {
            "fingerprint": "abc1234567890001",
            "source": "greenhouse",
            "company": "Stripe",
            "title": "Senior Engineer",
            "location": "SF",
            "remote": False,
            "url": "https://stripe.com/1",
            "salary_raw": "$180k",
            "scraped_at": datetime.now(timezone.utc),
            "seniority_guess": "senior",
        }
        with patch("api.routes.jobs._query_jobs", return_value=([mock_row], 1)):
            resp = client.get("/jobs", headers=auth_headers)
        assert resp.status_code == 200
        data = resp.json()
        assert data["total"] == 1
        assert data["items"][0]["company"] == "Stripe"
        assert "has_next" in data

    def test_pagination_params(self, client, auth_headers):
        with patch("api.routes.jobs._query_jobs", return_value=([], 0)):
            resp = client.get("/jobs?page=2&page_size=10", headers=auth_headers)
        assert resp.status_code == 200

    def test_filter_params_accepted(self, client, auth_headers):
        with patch("api.routes.jobs._query_jobs", return_value=([], 0)):
            resp = client.get(
                "/jobs?company=stripe&remote_only=true&seniority=senior",
                headers=auth_headers,
            )
        assert resp.status_code == 200


class TestSearchRoutes:
    def test_search_returns_results(self, client, auth_headers):
        mock_results = [{
            "fingerprint": "abc1234567890001",
            "company": "Stripe",
            "title": "Backend Engineer",
            "location": "SF",
            "remote": False,
            "url": "https://stripe.com/1",
            "salary_raw": None,
            "scraped_at": datetime.now(timezone.utc),
            "rrf_score": 0.016,
        }]
        with patch("api.routes.search.hybrid_search", new_callable=AsyncMock, return_value=mock_results):
            with patch("asyncpg.create_pool", new_callable=AsyncMock):
                resp = client.post(
                    "/search",
                    json={"query": "backend python kafka"},
                    headers=auth_headers,
                )
        assert resp.status_code == 200
        data = resp.json()
        assert data["query"] == "backend python kafka"
        assert len(data["results"]) == 1

    def test_search_query_too_short_rejected(self, client, auth_headers):
        resp = client.post("/search", json={"query": "a"}, headers=auth_headers)
        assert resp.status_code == 422   # Pydantic validation

    def test_search_unauthenticated_rejected(self, client):
        resp = client.post("/search", json={"query": "python engineer"})
        assert resp.status_code == 401
