"""
api/routes/tasks.py

Background task endpoints.
POST /tasks/scrape  → trigger async scrape pipeline via Celery
POST /tasks/embed   → enqueue embedding for all unembedded postings
GET  /tasks/{id}    → poll task status
"""

from __future__ import annotations

from datetime import datetime
from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel

from api.auth import CurrentUser
from api.middleware.rate_limit import check_rate_limit

router = APIRouter(prefix="/tasks", tags=["tasks"])


class TaskStatus(BaseModel):
    task_id: str
    status: str          # PENDING | STARTED | SUCCESS | FAILURE | RETRY
    result: dict | None = None
    error:  str | None  = None


@router.post("/scrape", response_model=TaskStatus, status_code=202)
async def trigger_scrape(request: Request, user: CurrentUser) -> TaskStatus:
    """
    Trigger a full scrape pipeline run asynchronously.
    Returns immediately with a task_id. Poll GET /tasks/{id} for status.
    """
    await check_rate_limit(request, multiplier=5)
    try:
        from api.workers.tasks import trigger_scrape as scrape_task
        task = scrape_task.delay()
        return TaskStatus(task_id=task.id, status="PENDING")
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Celery unavailable: {exc}")


@router.post("/embed", response_model=TaskStatus, status_code=202)
async def trigger_embed(request: Request, user: CurrentUser) -> TaskStatus:
    """Enqueue embedding generation for all postings missing embeddings."""
    await check_rate_limit(request, multiplier=5)
    try:
        from api.workers.tasks import embed_all_unembedded
        task = embed_all_unembedded.delay()
        return TaskStatus(task_id=task.id, status="PENDING")
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Celery unavailable: {exc}")


@router.get("/{task_id}", response_model=TaskStatus)
async def get_task_status(task_id: str, request: Request, user: CurrentUser) -> TaskStatus:
    """Poll the status of a background task."""
    await check_rate_limit(request, multiplier=5)
    try:
        from celery.result import AsyncResult
        from api.workers.tasks import celery_app
        result = AsyncResult(task_id, app=celery_app)

        status = result.status
        task_result = None
        error = None

        if status == "SUCCESS":
            task_result = result.result if isinstance(result.result, dict) else {"result": str(result.result)}
        elif status == "FAILURE":
            error = str(result.result)

        return TaskStatus(task_id=task_id, status=status, result=task_result, error=error)

    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Cannot reach task backend: {exc}")
