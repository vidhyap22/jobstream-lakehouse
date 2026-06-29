"""
api/routes/websocket.py

Real-time job feed via WebSocket.

Architecture:
    Kafka (job.postings) → Consumer → Broadcast → WebSocket clients

The Kafka→WebSocket bridge runs as a background asyncio task when the
first client connects, and stops when the last disconnects.

Clients subscribe and receive new job postings as JSON within ~1s of
the Kafka message being produced.

Why this matters:
  - Demonstrates you can bridge streaming infra to real-time UI
  - WebSockets + async Kafka is a common pattern in data-heavy products
  - Shows understanding of connection lifecycle management
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone

from fastapi import APIRouter, WebSocket, WebSocketDisconnect, status
from jose import JWTError

from api.auth import decode_token

logger = logging.getLogger(__name__)

router = APIRouter(tags=["websocket"])


# ── Connection manager ────────────────────────────────────────────────────

class ConnectionManager:
    """
    Manages all active WebSocket connections and broadcasts messages to them.
    Thread-safe via asyncio — no locks needed in a single-process server.
    """

    def __init__(self) -> None:
        self._connections: set[WebSocket] = set()
        self._kafka_task: asyncio.Task | None = None

    @property
    def count(self) -> int:
        return len(self._connections)

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self._connections.add(ws)
        logger.info("WS client connected. Active connections: %d", self.count)

        # Start Kafka bridge when first client connects
        if self.count == 1 and self._kafka_task is None:
            self._kafka_task = asyncio.create_task(self._kafka_bridge())
            logger.info("Kafka→WebSocket bridge started")

        # Emit metrics
        try:
            from observability.otel import get_metrics
            get_metrics().active_ws_connections.add(1)
        except Exception:
            pass

    async def disconnect(self, ws: WebSocket) -> None:
        self._connections.discard(ws)
        logger.info("WS client disconnected. Active connections: %d", self.count)

        # Stop Kafka bridge when last client leaves
        if self.count == 0 and self._kafka_task is not None:
            self._kafka_task.cancel()
            self._kafka_task = None
            logger.info("Kafka→WebSocket bridge stopped (no clients)")

        try:
            from observability.otel import get_metrics
            get_metrics().active_ws_connections.add(-1)
        except Exception:
            pass

    async def broadcast(self, message: dict) -> None:
        """Send a message to all connected clients. Remove dead connections."""
        dead: set[WebSocket] = set()
        payload = json.dumps(message, default=str)

        for ws in list(self._connections):
            try:
                await ws.send_text(payload)
            except Exception:
                dead.add(ws)

        for ws in dead:
            self._connections.discard(ws)

    # ── Kafka bridge ──────────────────────────────────────────────────

    async def _kafka_bridge(self) -> None:
        """
        Long-running background task: consumes job.postings from Kafka
        and broadcasts each message to all connected WebSocket clients.

        Restarts automatically on Kafka connection errors.
        """
        import os
        KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
        TOPIC = "job.postings"

        while True:
            try:
                from aiokafka import AIOKafkaConsumer
                consumer = AIOKafkaConsumer(
                    TOPIC,
                    bootstrap_servers=KAFKA_BOOTSTRAP,
                    group_id="job-tracker-ws-bridge",
                    auto_offset_reset="latest",   # only new messages for live feed
                    enable_auto_commit=True,
                )
                await consumer.start()
                logger.info("Kafka bridge consuming from %s", TOPIC)

                try:
                    async for msg in consumer:
                        if not self._connections:
                            break   # no clients — exit inner loop to cancel task
                        try:
                            payload = json.loads(msg.value.decode())
                            # Add event metadata
                            payload["_event"] = "new_job"
                            payload["_received_at"] = datetime.now(timezone.utc).isoformat()
                            await self.broadcast(payload)
                        except (json.JSONDecodeError, Exception) as exc:
                            logger.warning("WS bridge: failed to broadcast message: %s", exc)
                finally:
                    await consumer.stop()

            except asyncio.CancelledError:
                logger.info("Kafka bridge task cancelled")
                return
            except Exception as exc:
                logger.error("Kafka bridge error: %s — retrying in 5s", exc)
                await asyncio.sleep(5)


# ── Singleton manager ─────────────────────────────────────────────────────

manager = ConnectionManager()


# ── Route ─────────────────────────────────────────────────────────────────

@router.websocket("/ws/jobs")
async def jobs_websocket(websocket: WebSocket) -> None:
    """
    Real-time WebSocket feed of new job postings.

    Authentication: send JWT as query param ?token=<jwt>
    (WebSocket protocol doesn't support Authorization headers)

    Message format:
    {
        "_event":       "new_job",
        "_received_at": "2025-05-20T12:00:00Z",
        "fingerprint":  "abc123",
        "company":      "Stripe",
        "title":        "Senior Backend Engineer",
        ...
    }
    """
    # ── Auth via query param ───────────────────────────────────────────
    token = websocket.query_params.get("token")
    if not token:
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return

    try:
        user = decode_token(token)
    except Exception:
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return

    # ── Connection lifecycle ───────────────────────────────────────────
    await manager.connect(websocket)
    try:
        # Send welcome message
        await websocket.send_json({
            "_event": "connected",
            "user":   user.sub,
            "active_connections": manager.count,
            "message": "Subscribed to live job feed. New postings will appear here.",
        })

        # Keep connection alive — handle ping/pong and client disconnects
        while True:
            try:
                data = await asyncio.wait_for(websocket.receive_text(), timeout=30.0)
                # Handle client ping
                if data == "ping":
                    await websocket.send_text("pong")
            except asyncio.TimeoutError:
                # Send server-side keepalive ping
                await websocket.send_json({"_event": "keepalive", "ts": datetime.now(timezone.utc).isoformat()})
            except WebSocketDisconnect:
                break

    except WebSocketDisconnect:
        pass
    finally:
        await manager.disconnect(websocket)
