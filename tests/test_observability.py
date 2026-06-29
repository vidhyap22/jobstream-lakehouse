"""
tests/test_observability.py

Tests for Phase 5: OTel metrics, WebSocket connection manager,
Prometheus text format, and live feed logic.
No live Kafka, Grafana, or Tempo needed.
"""

import pytest
import asyncio
import json
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch


# ── OTel metrics tests ────────────────────────────────────────────────────

class TestOTelSetup:
    def test_get_tracer_returns_tracer(self):
        from observability.otel import get_tracer
        tracer = get_tracer()
        assert tracer is not None

    def test_get_meter_returns_meter(self):
        from observability.otel import get_meter
        meter = get_meter()
        assert meter is not None

    def test_metrics_instruments_created(self):
        from observability.otel import get_metrics
        m = get_metrics()
        assert m.scrape_duration_ms is not None
        assert m.rows_ingested_total is not None
        assert m.cache_hits is not None
        assert m.cache_misses is not None
        assert m.dlq_messages is not None
        assert m.active_ws_connections is not None
        assert m.search_latency_ms is not None
        assert m.cdc_changes_detected is not None

    def test_metrics_singleton(self):
        from observability.otel import get_metrics
        a = get_metrics()
        b = get_metrics()
        assert a is b

    def test_span_context_manager(self):
        from observability.otel import span
        executed = False
        with span("test.operation", {"key": "value"}):
            executed = True
        assert executed

    def test_span_records_exception(self):
        from observability.otel import span
        with pytest.raises(ValueError):
            with span("test.error"):
                raise ValueError("test error")

    def test_timed_decorator_async(self):
        from observability.otel import timed
        import asyncio

        @timed("test.latency_ms")
        async def slow_op():
            await asyncio.sleep(0.01)
            return 42

        result = asyncio.run(slow_op())
        assert result == 42

    def test_timed_decorator_sync(self):
        from observability.otel import timed

        @timed("test.sync_latency_ms")
        def fast_op():
            return "done"

        assert fast_op() == "done"


# ── WebSocket connection manager tests ────────────────────────────────────

class TestConnectionManager:
    @pytest.fixture
    def manager(self):
        from api.routes.websocket import ConnectionManager
        return ConnectionManager()

    @pytest.mark.asyncio
    async def test_connect_increments_count(self, manager):
        ws = AsyncMock()
        ws.accept = AsyncMock()
        await manager.connect(ws)
        assert manager.count == 1
        # Cleanup
        manager._kafka_task.cancel() if manager._kafka_task else None
        manager._connections.clear()

    @pytest.mark.asyncio
    async def test_disconnect_decrements_count(self, manager):
        ws = AsyncMock()
        ws.accept = AsyncMock()
        manager._connections.add(ws)
        await manager.disconnect(ws)
        assert manager.count == 0

    @pytest.mark.asyncio
    async def test_broadcast_sends_to_all(self, manager):
        ws1 = AsyncMock()
        ws2 = AsyncMock()
        manager._connections = {ws1, ws2}

        await manager.broadcast({"_event": "new_job", "company": "Stripe"})

        ws1.send_text.assert_called_once()
        ws2.send_text.assert_called_once()

        # Verify payload is valid JSON
        payload = json.loads(ws1.send_text.call_args[0][0])
        assert payload["company"] == "Stripe"

    @pytest.mark.asyncio
    async def test_broadcast_removes_dead_connections(self, manager):
        good_ws = AsyncMock()
        dead_ws = AsyncMock()
        dead_ws.send_text.side_effect = Exception("connection closed")

        manager._connections = {good_ws, dead_ws}
        await manager.broadcast({"_event": "test"})

        # Dead connection should be removed
        assert dead_ws not in manager._connections
        assert good_ws in manager._connections

    @pytest.mark.asyncio
    async def test_broadcast_empty_connections(self, manager):
        """Should not raise when no connections."""
        await manager.broadcast({"_event": "test"})  # no error

    def test_count_is_zero_initially(self, manager):
        assert manager.count == 0

    @pytest.mark.asyncio
    async def test_kafka_task_started_on_first_connect(self, manager):
        ws = AsyncMock()
        ws.accept = AsyncMock()
        assert manager._kafka_task is None
        await manager.connect(ws)
        assert manager._kafka_task is not None
        # Cleanup
        if manager._kafka_task:
            manager._kafka_task.cancel()
            try:
                await manager._kafka_task
            except asyncio.CancelledError:
                pass
        manager._connections.clear()

    @pytest.mark.asyncio
    async def test_kafka_task_cancelled_on_last_disconnect(self, manager):
        ws = AsyncMock()
        ws.accept = AsyncMock()
        await manager.connect(ws)
        task = manager._kafka_task

        await manager.disconnect(ws)
        assert manager._kafka_task is None
        # Task should be in cancelling/cancelled state — give event loop a tick
        await asyncio.sleep(0)
        assert task.cancelled() or task.cancelling() or task.done()


# ── Prometheus text format tests ──────────────────────────────────────────

class TestPrometheusFormat:
    def test_gauge_format(self):
        from observability.prometheus import _gauge
        output = _gauge("my_metric", 42.5, help_text="A test metric")
        assert "# HELP my_metric A test metric" in output
        assert "# TYPE my_metric gauge" in output
        assert "my_metric 42.5" in output

    def test_gauge_with_labels(self):
        from observability.prometheus import _gauge
        output = _gauge("postings_by_source", 100, labels={"source": "greenhouse"})
        assert 'source="greenhouse"' in output
        assert "100" in output

    def test_counter_format(self):
        from observability.prometheus import _counter
        output = _counter("hits_total", 999)
        assert "# TYPE hits_total counter" in output
        assert "hits_total 999" in output

    def test_multiple_label_values(self):
        from observability.prometheus import _gauge
        lines = []
        for source in ["greenhouse", "lever", "github_jobs"]:
            lines.append(_gauge(
                "job_tracker_postings_by_source", 100,
                labels={"source": source},
            ))
        combined = "\n".join(lines)
        assert "greenhouse" in combined
        assert "lever" in combined
        assert "github_jobs" in combined


# ── WebSocket route auth tests ────────────────────────────────────────────

class TestWebSocketAuth:
    def test_valid_token_accepted(self):
        from api.auth import create_access_token, decode_token
        token = create_access_token("user@example.com")
        payload = decode_token(token.access_token)
        assert payload.sub == "user@example.com"

    def test_missing_token_should_close(self):
        """WebSocket with no token param should raise WebSocketDisconnect (server closes)."""
        from fastapi.testclient import TestClient
        from starlette.websockets import WebSocketDisconnect
        from unittest.mock import patch, AsyncMock
        import api.middleware.rate_limit as rl_module

        mock_redis = AsyncMock()
        mock_redis.incr.return_value = 1
        mock_redis.expire.return_value = True
        mock_redis.get.return_value = None
        mock_redis.set.return_value = True
        mock_redis.keys.return_value = []

        with patch.object(rl_module, "get_redis", return_value=mock_redis):
            from api.main import app
            client = TestClient(app)
            with pytest.raises(WebSocketDisconnect):
                with client.websocket_connect("/ws/jobs") as ws:
                    pass

    def test_invalid_token_rejected(self):
        from api.auth import decode_token
        from fastapi import HTTPException
        with pytest.raises(HTTPException):
            decode_token("invalid.token.value")


# ── Integrated: metrics endpoint responds ────────────────────────────────

class TestMetricsEndpoint:
    @pytest.fixture
    def client(self):
        import api.middleware.rate_limit as rl_module
        mock_redis = AsyncMock()
        mock_redis.incr.return_value = 1
        mock_redis.expire.return_value = True
        mock_redis.get.return_value = None
        mock_redis.set.return_value = True
        mock_redis.keys.return_value = []

        with patch.object(rl_module, "get_redis", return_value=mock_redis):
            from fastapi.testclient import TestClient
            from api.main import app
            with TestClient(app, raise_server_exceptions=False) as c:
                yield c

    def test_metrics_endpoint_returns_200(self, client):
        with patch("observability.prometheus.collect_postgres_metrics", new_callable=AsyncMock, return_value={}):
            with patch("observability.prometheus.collect_redis_metrics", new_callable=AsyncMock, return_value={}):
                resp = client.get("/metrics")
        assert resp.status_code == 200

    def test_metrics_content_type_is_text(self, client):
        with patch("observability.prometheus.collect_postgres_metrics", new_callable=AsyncMock, return_value={}):
            with patch("observability.prometheus.collect_redis_metrics", new_callable=AsyncMock, return_value={}):
                resp = client.get("/metrics")
        assert "text/plain" in resp.headers["content-type"]

    def test_metrics_contains_required_fields(self, client):
        mock_pg = {
            "row_count": 1500, "company_count": 42,
            "dlq_count": 3, "last_scrape": 1716216000,
            "source_counts": {"greenhouse": 800, "lever": 700},
        }
        mock_redis = {"hits": 200, "misses": 50, "cache_keys": 15}
        with patch("observability.prometheus.collect_postgres_metrics", new_callable=AsyncMock, return_value=mock_pg):
            with patch("observability.prometheus.collect_redis_metrics", new_callable=AsyncMock, return_value=mock_redis):
                resp = client.get("/metrics")
        body = resp.text
        assert "job_tracker_total_postings" in body
        assert "job_tracker_unique_companies" in body
        assert "job_tracker_cache_hit_ratio" in body
        assert "1500" in body
        assert "42" in body
