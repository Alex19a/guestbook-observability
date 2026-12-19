import time
from contextlib import asynccontextmanager
from typing import Any

import psycopg
import structlog
from fastapi import FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel

from app.config import settings
from app.logging_config import setup_logging

setup_logging()
logger = structlog.get_logger()

REQUEST_COUNT = Counter(
    "http_requests_total",
    "Total HTTP requests",
    ["method", "endpoint", "status"],
)
REQUEST_LATENCY = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["method", "endpoint"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)


def init_db() -> None:
    if not settings.database_url:
        return
    with psycopg.connect(
        settings.database_url, connect_timeout=settings.db_connect_timeout
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS messages (
                    id SERIAL PRIMARY KEY,
                    author VARCHAR(100) NOT NULL,
                    text TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                """
            )
        conn.commit()


@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        init_db()
        logger.info("db_initialized")
    except Exception as exc:
        logger.warning("db_init_failed", error=str(exc))
    yield


app = FastAPI(title="Guestbook Observability", lifespan=lifespan)


@app.middleware("http")
async def observability_middleware(request: Request, call_next):
    start_time = time.perf_counter()
    path = request.url.path
    method = request.method

    try:
        response = await call_next(request)
        status_code = response.status_code
    except Exception as exc:
        duration = time.perf_counter() - start_time
        REQUEST_COUNT.labels(method=method, endpoint=path, status="500").inc()
        REQUEST_LATENCY.labels(method=method, endpoint=path).observe(duration)
        logger.error(
            "http_request_failed",
            method=method,
            path=path,
            status_code=500,
            duration_ms=round(duration * 1000, 2),
            error=str(exc),
        )
        raise

    duration = time.perf_counter() - start_time
    if path != "/metrics":
        REQUEST_COUNT.labels(
            method=method, endpoint=path, status=str(status_code)
        ).inc()
        REQUEST_LATENCY.labels(method=method, endpoint=path).observe(duration)
        logger.info(
            "http_request",
            method=method,
            path=path,
            status_code=status_code,
            duration_ms=round(duration * 1000, 2),
        )
    return response


class MessageIn(BaseModel):
    author: str
    text: str


class AlertItem(BaseModel):
    status: str
    labels: dict[str, Any] = {}
    annotations: dict[str, Any] = {}
    startsAt: str | None = None
    endsAt: str | None = None


class AlertmanagerWebhookPayload(BaseModel):
    receiver: str | None = None
    status: str
    alerts: list[AlertItem] = []
    commonLabels: dict[str, Any] = {}
    commonAnnotations: dict[str, Any] = {}


@app.get("/health")
def liveness():
    return {"status": "alive"}


@app.get("/ready")
def readiness():
    try:
        with psycopg.connect(
            settings.database_url, connect_timeout=settings.db_connect_timeout
        ) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
                cur.fetchone()
        return {"status": "ready"}
    except Exception as exc:
        logger.error("readiness_check_failed", error=str(exc))
        raise HTTPException(status_code=503, detail="Database unavailable")


@app.get("/metrics")
def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/messages")
def get_messages():
    try:
        with psycopg.connect(
            settings.database_url, connect_timeout=settings.db_connect_timeout
        ) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT id, author, text FROM messages ORDER BY id DESC;")
                rows = cur.fetchall()
        return [{"id": r[0], "author": r[1], "text": r[2]} for r in rows]
    except Exception as exc:
        logger.error("get_messages_failed", error=str(exc))
        raise HTTPException(status_code=503, detail="Database error")


@app.post("/messages", status_code=201)
def create_message(msg: MessageIn):
    try:
        with psycopg.connect(
            settings.database_url, connect_timeout=settings.db_connect_timeout
        ) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO messages (author, text) VALUES (%s, %s) RETURNING id;",
                    (msg.author, msg.text),
                )
                new_id = cur.fetchone()[0]
            conn.commit()
        return {"id": new_id, "author": msg.author, "text": msg.text}
    except Exception as exc:
        logger.error("create_message_failed", error=str(exc))
        raise HTTPException(status_code=503, detail="Database error")


@app.post("/alerts/webhook")
def alerts_webhook(payload: AlertmanagerWebhookPayload):
    logger.warning(
        "alert_received",
        status=payload.status,
        receiver=payload.receiver,
        alert_count=len(payload.alerts),
        alerts=[a.model_dump() for a in payload.alerts],
    )
    return {"received": True, "count": len(payload.alerts)}
