"""
api/search.py

Hybrid search: BM25 keyword + pgvector semantic similarity + reranking.

Two-stage retrieval:
  Stage 1: BM25 full-text search (Postgres tsvector) → top 50 candidates
  Stage 2: Vector similarity (pgvector cosine) → re-score candidates
  Stage 3: Combine scores (RRF fusion) → return top N

Why hybrid beats pure vector search:
  - BM25 handles exact company/title matches ("Stripe backend")
  - Vectors handle semantic matches ("distributed systems" ≈ "infrastructure engineer")
  - RRF fusion avoids tuning a linear blend weight

Why this matters for the portfolio:
  - pgvector is the standard way to do vector search in Postgres
  - Hybrid search is what production search systems (Elastic, Pinecone) do
  - Shows you understand both IR and ML search paradigms
"""

from __future__ import annotations

import logging
import os
from typing import Any

logger = logging.getLogger(__name__)

POSTGRES_DSN = os.getenv("POSTGRES_DSN", "postgresql://jobtracker:jobtracker@localhost:5432/jobtracker")
EMBEDDING_DIM = 384


# ── Embedding model (lazy-loaded to avoid startup cost) ───────────────────

_embed_model = None

def get_embed_model():
    """
    Lazy-load sentence-transformers model.
    Falls back to a zero-vector stub if sentence-transformers not installed
    (so the API still starts for non-semantic queries).
    """
    global _embed_model
    if _embed_model is not None:
        return _embed_model
    try:
        from sentence_transformers import SentenceTransformer
        _embed_model = SentenceTransformer("all-MiniLM-L6-v2")
        logger.info("Loaded embedding model: all-MiniLM-L6-v2")
    except ImportError:
        logger.warning(
            "sentence-transformers not installed. Semantic search disabled. "
            "Install with: pip install sentence-transformers"
        )
        _embed_model = None
    return _embed_model


def embed_query(text: str) -> list[float] | None:
    """Embed a search query. Returns None if model unavailable."""
    model = get_embed_model()
    if model is None:
        return None
    vec = model.encode(text, normalize_embeddings=True)
    return vec.tolist()


# ── Postgres schema for search ────────────────────────────────────────────

SEARCH_DDL = """
-- Enable pgvector extension (run once)
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;  -- for BM25-style trigram search

-- Embeddings table: one row per job posting
CREATE TABLE IF NOT EXISTS job_embeddings (
    fingerprint  TEXT PRIMARY KEY REFERENCES raw_job_postings(fingerprint) ON DELETE CASCADE,
    embedding    vector(384),                    -- all-MiniLM-L6-v2 dim
    embedded_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- HNSW index for fast ANN search (much faster than IVFFlat for <1M rows)
CREATE INDEX IF NOT EXISTS idx_job_embeddings_hnsw
    ON job_embeddings USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);

-- Full-text search index on title + company + description
ALTER TABLE raw_job_postings
    ADD COLUMN IF NOT EXISTS search_vector tsvector
    GENERATED ALWAYS AS (
        setweight(to_tsvector('english', COALESCE(title, '')), 'A') ||
        setweight(to_tsvector('english', COALESCE(company, '')), 'B') ||
        setweight(to_tsvector('english', COALESCE(description, '')), 'C')
    ) STORED;

CREATE INDEX IF NOT EXISTS idx_job_postings_fts
    ON raw_job_postings USING gin(search_vector);
"""


# ── BM25 search (Postgres full-text) ─────────────────────────────────────

BM25_SQL = """
SELECT
    j.fingerprint,
    j.company,
    j.title,
    j.location,
    j.remote,
    j.url,
    j.salary_raw,
    j.scraped_at,
    ts_rank_cd(j.search_vector, query) AS bm25_score
FROM raw_job_postings j,
     plainto_tsquery('english', $1) AS query
WHERE j.search_vector @@ query
ORDER BY bm25_score DESC
LIMIT $2
"""


async def bm25_search(
    pool,
    query_text: str,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """BM25 full-text search over title + company + description."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(BM25_SQL, query_text, limit)
    return [dict(r) for r in rows]


# ── Vector search (pgvector) ──────────────────────────────────────────────

VECTOR_SQL = """
SELECT
    j.fingerprint,
    j.company,
    j.title,
    j.location,
    j.remote,
    j.url,
    j.salary_raw,
    j.scraped_at,
    1 - (e.embedding <=> $1::vector) AS vector_score
FROM job_embeddings e
JOIN raw_job_postings j USING (fingerprint)
ORDER BY e.embedding <=> $1::vector
LIMIT $2
"""


async def vector_search(
    pool,
    query_embedding: list[float],
    limit: int = 50,
) -> list[dict[str, Any]]:
    """Cosine similarity search using pgvector HNSW index."""
    embedding_str = f"[{','.join(str(x) for x in query_embedding)}]"
    async with pool.acquire() as conn:
        rows = await conn.fetch(VECTOR_SQL, embedding_str, limit)
    return [dict(r) for r in rows]


# ── RRF fusion (Reciprocal Rank Fusion) ───────────────────────────────────

def rrf_fuse(
    bm25_results: list[dict],
    vector_results: list[dict],
    k: int = 60,
    top_n: int = 20,
) -> list[dict]:
    """
    Combine BM25 and vector rankings using Reciprocal Rank Fusion.

    RRF score = 1/(k + rank_bm25) + 1/(k + rank_vector)

    k=60 is the standard constant from the original RRF paper.
    No weight tuning needed — RRF is robust across domains.
    """
    scores: dict[str, float] = {}
    meta: dict[str, dict] = {}

    for rank, result in enumerate(bm25_results, start=1):
        fp = result["fingerprint"]
        scores[fp] = scores.get(fp, 0) + 1.0 / (k + rank)
        meta[fp] = result

    for rank, result in enumerate(vector_results, start=1):
        fp = result["fingerprint"]
        scores[fp] = scores.get(fp, 0) + 1.0 / (k + rank)
        if fp not in meta:
            meta[fp] = result

    ranked = sorted(scores.items(), key=lambda x: x[1], reverse=True)[:top_n]
    return [
        {**meta[fp], "rrf_score": round(score, 6)}
        for fp, score in ranked
    ]


# ── Main hybrid search entrypoint ─────────────────────────────────────────

async def hybrid_search(
    pool,
    query: str,
    limit: int = 20,
    filters: dict | None = None,
) -> list[dict]:
    """
    Hybrid search pipeline:
      1. BM25 over tsvector index (fast, exact keyword match)
      2. Vector cosine search via pgvector HNSW (semantic similarity)
      3. RRF fusion to combine rankings
      4. Optional post-filter (remote, company, source)

    Falls back to BM25-only if embedding model unavailable.
    """
    import asyncio

    # Stage 1: BM25
    bm25_task = bm25_search(pool, query, limit=50)

    # Stage 2: Vector (if model available)
    embedding = embed_query(query)
    if embedding:
        bm25_results, vector_results = await asyncio.gather(
            bm25_task,
            vector_search(pool, embedding, limit=50),
        )
        results = rrf_fuse(bm25_results, vector_results, top_n=limit * 2)
    else:
        bm25_results = await bm25_task
        results = bm25_results[:limit * 2]

    # Stage 3: Post-filter
    if filters:
        if filters.get("remote"):
            results = [r for r in results if r.get("remote")]
        if filters.get("company"):
            q = filters["company"].lower()
            results = [r for r in results if q in (r.get("company") or "").lower()]
        if filters.get("source"):
            results = [r for r in results if r.get("source") == filters["source"]]

    return results[:limit]
