"""
api/main.py

FastAPI application entrypoint.

Run:
    uvicorn api.main:app --reload --port 8000

Docs:
    http://localhost:8000/docs   (Swagger UI)
    http://localhost:8000/redoc  (ReDoc)
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from api.routes import auth, jobs, search, companies, tasks
from api.routes.websocket import router as ws_router
from observability.prometheus import metrics_router

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger(__name__)


# ── Lifespan (startup / shutdown) ─────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Run startup tasks, yield, then run shutdown tasks."""
    logger.info("API starting up…")

    # Initialize OpenTelemetry
    try:
        from observability.otel import setup_tracer, setup_meter
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
        setup_tracer()
        setup_meter()
        FastAPIInstrumentor.instrument_app(app)
        logger.info("OpenTelemetry instrumentation active")
    except Exception as exc:
        logger.warning("OTel setup failed (non-fatal): %s", exc)

    # Warm the embedding model in the background (don't block startup)
    try:
        from api.search import get_embed_model
        import asyncio
        loop = asyncio.get_event_loop()
        await loop.run_in_executor(None, get_embed_model)
    except Exception as exc:
        logger.warning("Could not pre-load embedding model: %s", exc)

    yield

    logger.info("API shutting down…")
    try:
        from api.middleware.rate_limit import _redis
        if _redis:
            await _redis.aclose()
    except Exception:
        pass


# ── App ───────────────────────────────────────────────────────────────────

app = FastAPI(
    title="Job Tracker API",
    description="""
## Backend + Data Engineering Portfolio Project

A production-grade job tracking API built on:
- **Kafka** event streaming
- **Apache Iceberg + Parquet** data lake
- **dbt** incremental models + SCD2 snapshots
- **pgvector** hybrid semantic search
- **Celery** async background tasks
- **Redis** caching + rate limiting

### Auth
All endpoints require a Bearer JWT. Get one via `POST /auth/token`.
    """,
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)

# ── CORS ──────────────────────────────────────────────────────────────────
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000", "http://localhost:8501"],  # React + Streamlit
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ── Routes ────────────────────────────────────────────────────────────────
app.include_router(auth.router)
app.include_router(jobs.router)
app.include_router(search.router)
app.include_router(companies.router)
app.include_router(tasks.router)
app.include_router(ws_router)
app.include_router(metrics_router)


# ── Health + meta endpoints ───────────────────────────────────────────────

@app.get("/health", tags=["meta"])
async def health() -> dict:
    """Liveness probe. Returns service status + component health."""
    import asyncpg, os
    from redis.asyncio import Redis

    components: dict[str, str] = {}

    # Postgres
    try:
        pool = await asyncpg.create_pool(
            os.getenv("POSTGRES_DSN", "postgresql://jobtracker:jobtracker@localhost:5432/jobtracker"),
            min_size=1, max_size=1,
        )
        await pool.fetchval("SELECT 1")
        await pool.close()
        components["postgres"] = "ok"
    except Exception as exc:
        components["postgres"] = f"error: {exc}"

    # Redis
    try:
        r = Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"))
        await r.ping()
        await r.aclose()
        components["redis"] = "ok"
    except Exception as exc:
        components["redis"] = f"error: {exc}"

    overall = "healthy" if all(v == "ok" for v in components.values()) else "degraded"
    return {"status": overall, "components": components}


@app.get("/", tags=["meta"])
async def root() -> dict:
    return {
        "name": "Job Tracker API",
        "version": "1.0.0",
        "docs": "/docs",
        "health": "/health",
    }


# ── Global exception handler ──────────────────────────────────────────────

@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.error("Unhandled exception on %s %s: %s", request.method, request.url, exc)
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={"detail": "Internal server error"},
    )
