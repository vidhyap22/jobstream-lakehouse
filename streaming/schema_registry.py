"""
streaming/schema_registry.py

Thin wrapper around the Confluent Schema Registry REST API.
Handles:
  - Schema registration + caching
  - Schema evolution validation (backward compatibility)
  - Avro serialization/deserialization for Kafka messages

In dev: Schema Registry runs in docker-compose on port 8081.
In prod: swap SCHEMA_REGISTRY_URL for your Confluent Cloud endpoint.
"""

from __future__ import annotations

import io
import json
import logging
import os
import struct
from functools import lru_cache
from pathlib import Path
from typing import Any

import fastavro
import httpx

logger = logging.getLogger(__name__)

SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
SCHEMAS_DIR = Path(__file__).parent / "schemas"

# Confluent wire format magic byte + 4-byte schema ID prefix
_MAGIC_BYTE = 0


class SchemaRegistryClient:
    """
    Registers Avro schemas and provides serialize/deserialize helpers.

    Confluent wire format:
        [0x00] [schema_id: 4 bytes big-endian] [avro bytes]
    """

    def __init__(self, url: str = SCHEMA_REGISTRY_URL) -> None:
        self.url = url.rstrip("/")
        self._client = httpx.Client(timeout=10.0)
        self._schema_cache: dict[int, dict] = {}   # id → parsed schema
        self._subject_cache: dict[str, int] = {}   # subject → schema_id

    # ------------------------------------------------------------------
    # Registration
    # ------------------------------------------------------------------

    def register(self, subject: str, schema: dict) -> int:
        """
        Register a schema under `subject`. Returns the schema ID.
        Idempotent: returns existing ID if schema is already registered.
        """
        payload = {"schema": json.dumps(schema)}
        resp = self._client.post(
            f"{self.url}/subjects/{subject}/versions",
            json=payload,
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        )
        resp.raise_for_status()
        schema_id = resp.json()["id"]
        self._subject_cache[subject] = schema_id
        logger.info("Registered schema '%s' → id=%d", subject, schema_id)
        return schema_id

    def register_from_file(self, subject: str, avsc_filename: str) -> int:
        """Load an .avsc file and register it."""
        path = SCHEMAS_DIR / avsc_filename
        schema = json.loads(path.read_text())
        return self.register(subject, schema)

    def get_schema(self, schema_id: int) -> dict:
        """Fetch schema by ID (with in-process cache)."""
        if schema_id in self._schema_cache:
            return self._schema_cache[schema_id]
        resp = self._client.get(f"{self.url}/schemas/ids/{schema_id}")
        resp.raise_for_status()
        schema = json.loads(resp.json()["schema"])
        self._schema_cache[schema_id] = schema
        return schema

    def check_compatibility(self, subject: str, schema: dict) -> bool:
        """
        Test backward compatibility before registering a new schema version.
        Returns True if compatible.
        """
        payload = {"schema": json.dumps(schema)}
        resp = self._client.post(
            f"{self.url}/compatibility/subjects/{subject}/versions/latest",
            json=payload,
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        )
        if resp.status_code == 404:
            return True  # no existing version — any schema is compatible
        resp.raise_for_status()
        return resp.json().get("is_compatible", False)

    # ------------------------------------------------------------------
    # Serialization (Confluent wire format)
    # ------------------------------------------------------------------

    def serialize(self, record: dict, schema_id: int, parsed_schema: dict) -> bytes:
        """
        Serialize a dict to Confluent Avro wire format:
            0x00 + schema_id (4 bytes big-endian) + avro payload
        """
        buf = io.BytesIO()
        buf.write(struct.pack(">bI", _MAGIC_BYTE, schema_id))
        fastavro.schemaless_writer(buf, parsed_schema, record)
        return buf.getvalue()

    def deserialize(self, data: bytes) -> tuple[int, dict]:
        """
        Deserialize Confluent Avro wire format.
        Returns (schema_id, record_dict).
        """
        if len(data) < 5:
            raise ValueError(f"Message too short ({len(data)} bytes) for Confluent wire format")

        magic, schema_id = struct.unpack(">bI", data[:5])
        if magic != _MAGIC_BYTE:
            raise ValueError(f"Expected magic byte 0x00, got 0x{magic:02x}")

        schema = self.get_schema(schema_id)
        parsed = fastavro.parse_schema(schema)
        record = fastavro.schemaless_reader(io.BytesIO(data[5:]), parsed)
        return schema_id, record

    def close(self) -> None:
        self._client.close()


# ── Bootstrap helper: register all schemas on startup ──────────────────────

def bootstrap_schemas(registry: SchemaRegistryClient) -> dict[str, int]:
    """
    Register all known schemas. Called once on service startup.
    Returns mapping of subject → schema_id.
    """
    schemas_to_register = [
        ("job.postings-value", "job_posting.avsc"),
        ("job.changes-value",  "job_change.avsc"),
    ]
    ids = {}
    for subject, filename in schemas_to_register:
        try:
            schema_id = registry.register_from_file(subject, filename)
            ids[subject] = schema_id
        except Exception as exc:
            logger.warning("Could not register schema '%s': %s", subject, exc)
    return ids
