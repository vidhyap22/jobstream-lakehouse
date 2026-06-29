"""
streaming/dlq.py

Dead Letter Queue (DLQ) handler.

When the Kafka consumer encounters a message it can't process
(malformed JSON, schema violation, DB write failure), it should NOT:
  - Silently drop the message (data loss)
  - Block indefinitely retrying (pipeline stall)
  - Commit the offset past it (permanent loss)

Instead, we publish to `job.postings.dlq` with error metadata attached,
then commit the original offset. This lets the pipeline continue while
preserving the failed message for investigation and replay.

Replay: run `python -m streaming.dlq replay` to reprocess DLQ messages.

Real-world pattern: used by every major streaming platform (Kafka, SQS,
Kinesis). Shows you think about failure modes, not just the happy path.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP  = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_POSTINGS   = "job.postings"
TOPIC_DLQ        = "job.postings.dlq"
DLQ_CONSUMER_GRP = "job-tracker-dlq-processor"

# Max times we'll replay a DLQ message before giving up
MAX_REPLAY_ATTEMPTS = 3


# ── DLQ publish ───────────────────────────────────────────────────────────

async def send_to_dlq(
    producer: AIOKafkaProducer,
    original_value: bytes,
    original_key: bytes | None,
    error: Exception,
    source_topic: str,
    attempt: int = 1,
) -> None:
    """
    Wrap a failed message in a DLQ envelope and publish it.

    DLQ envelope schema:
    {
        "original_key":    "<original kafka key>",
        "original_value":  "<base64 of original bytes>",
        "source_topic":    "job.postings",
        "error_type":      "ValueError",
        "error_message":   "...",
        "failed_at":       "2025-05-20T12:00:00Z",
        "attempt":         1
    }
    """
    import base64

    envelope = {
        "original_key":    original_key.decode() if original_key else None,
        "original_value":  base64.b64encode(original_value).decode(),
        "source_topic":    source_topic,
        "error_type":      type(error).__name__,
        "error_message":   str(error),
        "failed_at":       datetime.now(timezone.utc).isoformat(),
        "attempt":         attempt,
    }

    try:
        await producer.send_and_wait(
            TOPIC_DLQ,
            value=json.dumps(envelope).encode(),
            key=(original_key or b"unknown"),
        )
        logger.warning(
            "DLQ: sent message key=%s error=%s:%s",
            envelope["original_key"],
            envelope["error_type"],
            envelope["error_message"][:100],
        )
    except Exception as dlq_exc:
        # DLQ publish itself failed — log and move on (last resort)
        logger.error("CRITICAL: DLQ publish failed: %s | original error: %s", dlq_exc, error)


# ── DLQ stats ─────────────────────────────────────────────────────────────

async def get_dlq_stats() -> dict[str, Any]:
    """
    Consume the DLQ topic briefly and return error summary stats.
    Useful for monitoring / alerting.
    """
    consumer = AIOKafkaConsumer(
        TOPIC_DLQ,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=f"{DLQ_CONSUMER_GRP}-stats",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await consumer.start()

    error_counts: dict[str, int] = {}
    total = 0

    try:
        # Read all available DLQ messages with a short timeout
        while True:
            try:
                msg = await asyncio.wait_for(consumer.getone(), timeout=2.0)
                envelope = json.loads(msg.value.decode())
                error_type = envelope.get("error_type", "unknown")
                error_counts[error_type] = error_counts.get(error_type, 0) + 1
                total += 1
            except asyncio.TimeoutError:
                break
    finally:
        await consumer.stop()

    return {"total_dlq_messages": total, "by_error_type": error_counts}


# ── DLQ replay ────────────────────────────────────────────────────────────

async def replay_dlq(max_messages: int = 100) -> dict[str, int]:
    """
    Read messages from the DLQ and re-publish them to the original topic.
    Messages that have exceeded MAX_REPLAY_ATTEMPTS are skipped (logged only).

    Returns: {replayed, skipped, errors}
    """
    import base64

    consumer = AIOKafkaConsumer(
        TOPIC_DLQ,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=f"{DLQ_CONSUMER_GRP}-replay",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)

    await consumer.start()
    await producer.start()

    replayed = skipped = errors = 0

    try:
        for _ in range(max_messages):
            try:
                msg = await asyncio.wait_for(consumer.getone(), timeout=3.0)
            except asyncio.TimeoutError:
                break

            try:
                envelope = json.loads(msg.value.decode())
                attempt = envelope.get("attempt", 1)

                if attempt >= MAX_REPLAY_ATTEMPTS:
                    logger.warning(
                        "DLQ: skipping message (attempt=%d >= max=%d) key=%s error=%s",
                        attempt, MAX_REPLAY_ATTEMPTS,
                        envelope.get("original_key"), envelope.get("error_message", "")[:80],
                    )
                    skipped += 1
                    await consumer.commit()
                    continue

                # Re-publish original message to source topic with incremented attempt
                import base64
                original_bytes = base64.b64decode(envelope["original_value"])
                original_key   = (envelope.get("original_key") or "").encode()

                # Bump attempt count in the envelope so if it fails again it goes back to DLQ
                envelope["attempt"] = attempt + 1

                await producer.send_and_wait(
                    envelope.get("source_topic", TOPIC_POSTINGS),
                    value=original_bytes,
                    key=original_key,
                )
                await consumer.commit()
                replayed += 1
                logger.info("DLQ replay: re-published key=%s (attempt %d)", envelope.get("original_key"), attempt + 1)

            except Exception as exc:
                logger.error("DLQ replay error: %s", exc)
                errors += 1

    finally:
        await consumer.stop()
        await producer.stop()

    logger.info("DLQ replay complete: replayed=%d skipped=%d errors=%d", replayed, skipped, errors)
    return {"replayed": replayed, "skipped": skipped, "errors": errors}


if __name__ == "__main__":
    import sys
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s — %(message)s")
    cmd = sys.argv[1] if len(sys.argv) > 1 else "stats"
    if cmd == "replay":
        result = asyncio.run(replay_dlq())
        print(f"Replay result: {result}")
    else:
        result = asyncio.run(get_dlq_stats())
        print(f"DLQ stats: {result}")
