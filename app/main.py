"""Tomato Live — order dispatch & live tracking backend.

One deployable, clear modules:
  routers/     HTTP contract (auth, orders, riders, payments,
               support, eval hooks, ops)
  order_service.py  idempotent creation + state machine
  dispatch.py       async queue worker, offer lifecycle, capacity
  events.py         SSE pub/sub for live tracking
  geo.py            haversine/ETA + optional Redis GEO store
  support.py        grounded AI support via tool calls

Run:  uvicorn app.main:app --host 0.0.0.0 --port 8000
Docs: /docs   Health: /health
"""
from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from sqlalchemy import select
from starlette.exceptions import HTTPException as StarletteHTTPException

from .config import settings
from .db import SessionLocal, init_db
from .dispatch import start_dispatch, stop_dispatch
from .events import bus
from .errors import (
    ApiError,
    api_error_handler,
    http_error_handler,
    validation_error_handler,
)
from .geo import geo_rebuild
from .models import RiderLocation
from .ratelimit import RateLimitMiddleware
from .routers import auth, eval_actors, ops, orders, payments, riders, support


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    # Warm the Redis GEO index from the DB (source of truth) so a
    # restart never loses rider positions.
    with SessionLocal() as db:
        rows = [
            (row.rider_id, row.lat, row.lng)
            for row in db.scalars(select(RiderLocation)).all()
        ]
    geo_rebuild(rows)
    import asyncio

    bus.set_loop(asyncio.get_running_loop())
    start_dispatch()
    try:
        yield
    finally:
        await stop_dispatch()


app = FastAPI(
    title="Tomato Live API",
    description=(
        "Order dispatch and live tracking backend: idempotent orders, "
        "a strict state machine, async nearest-rider dispatch with "
        "30s offers and capacity caps, SSE live tracking with ETA, "
        "signed payment webhooks and grounded AI support."
    ),
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(RateLimitMiddleware)

app.add_exception_handler(ApiError, api_error_handler)
app.add_exception_handler(StarletteHTTPException, http_error_handler)
app.add_exception_handler(RequestValidationError, validation_error_handler)


@app.exception_handler(Exception)
async def unhandled_error_handler(_request: Request, exc: Exception):
    import logging

    logging.getLogger("tomato").exception("unhandled error", exc_info=exc)
    return JSONResponse(
        status_code=500,
        content={
            "detail": "Internal server error",
            "error": {"code": "INTERNAL_ERROR", "message": "Internal server error", "details": None},
        },
    )


app.include_router(auth.router)
app.include_router(orders.router)
app.include_router(riders.router)
app.include_router(payments.router)
app.include_router(support.router)
app.include_router(eval_actors.router)
app.include_router(ops.router)


@app.get("/health", tags=["meta"])
@app.get("/api/health", tags=["meta"], include_in_schema=False)
async def health():
    return {"status": "ok", "service": settings.app_name}


@app.get("/", tags=["meta"])
async def root():
    return {
        "service": "Tomato Live — order dispatch and live tracking backend",
        "docs": "/docs",
        "health": "/health",
        "contract": {
            "create_order": "POST /api/orders (Idempotency-Key header)",
            "order_status": "POST /api/orders/{id}/status",
            "rider_location": "POST /api/riders/{id}/location",
            "rider_offers": "GET /api/riders/{id}/offers",
            "accept_offer": "POST /api/riders/{id}/offers/{offer_id}/accept",
            "live_tracking_sse": "GET /api/orders/{id}/track",
            "payment_webhook": "POST /api/payments/webhook",
            "ai_support": "POST /api/support/ask",
            "eval_actors": "POST /api/eval/actors (EVAL_MODE=true)",
        },
    }
