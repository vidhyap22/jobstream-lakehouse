"""
api/config.py

Central config + shared clients (DB pool, Redis).
All settings read from env vars with sensible dev defaults.
"""

from __future__ import annotations

import os
from functools import lru_cache


class Settings:
    # ── Auth ────────────────────────────────────────────────────────
    SECRET_KEY: str      = os.getenv("SECRET_KEY", "dev-secret-change-in-prod-use-openssl-rand")
    ALGORITHM: str       = "HS256"
    ACCESS_TOKEN_EXPIRE_MINUTES: int = 60 * 8   # 8 hours

    # ── Database ────────────────────────────────────────────────────
    POSTGRES_DSN: str    = os.getenv("POSTGRES_DSN",  "postgresql://jobtracker:jobtracker@localhost:5432/jobtracker")
    ASYNC_POSTGRES_DSN: str = os.getenv("ASYNC_POSTGRES_DSN", "postgresql+asyncpg://jobtracker:jobtracker@localhost:5432/jobtracker")

    # ── Redis ───────────────────────────────────────────────────────
    REDIS_URL: str       = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    CACHE_TTL_SECS: int  = int(os.getenv("CACHE_TTL_SECS", "300"))   # 5 min
    RATE_LIMIT_RPM: int  = int(os.getenv("RATE_LIMIT_RPM", "100"))    # req/min per IP

    # ── Celery ──────────────────────────────────────────────────────
    CELERY_BROKER: str   = os.getenv("CELERY_BROKER", "redis://localhost:6379/1")
    CELERY_BACKEND: str  = os.getenv("CELERY_BACKEND", "redis://localhost:6379/2")

    # ── Search ──────────────────────────────────────────────────────
    EMBEDDING_MODEL: str = os.getenv("EMBEDDING_MODEL", "all-MiniLM-L6-v2")
    EMBEDDING_DIM: int   = 384    # all-MiniLM-L6-v2 output dim

    # ── Lake ────────────────────────────────────────────────────────
    LAKE_BASE: str       = os.getenv("LAKE_BASE", "data/lake")


@lru_cache
def get_settings() -> Settings:
    return Settings()
