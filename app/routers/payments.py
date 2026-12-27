"""Mock payment provider webhook (M6).

Contract (exact):
  POST /api/payments/webhook
  body:   {"id": ..., "type": "payment.succeeded",
           "data": {"order_id": ..., "amount": ...}}
  header: X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(
              secret, "<t>.<raw body>")>

Forged signatures and stale timestamps are rejected; a replayed
event id is acknowledged as a duplicate without re-applying it, so
processing is idempotent. An order can only be ACCEPTED after this
webhook has marked it PAID (enforced in the state machine).
"""
from __future__ import annotations

import hashlib
import hmac
import json
import time

from fastapi import APIRouter, Request
from sqlalchemy.orm import Session
from starlette.concurrency import run_in_threadpool

from ..config import settings
from ..db import SessionLocal, write_lock
from ..errors import ApiError
from ..models import Order, OrderEvent, PaymentEvent
from ..serializers import publish_order_event

router = APIRouter(prefix="/api/payments", tags=["payments"])


def _parse_signature(header: str | None) -> tuple[str, str]:
    if not header:
        raise ApiError(401, "INVALID_SIGNATURE", "Missing X-Signature header")
    parts = {}
    for chunk in header.split(","):
        if "=" in chunk:
            key, value = chunk.split("=", 1)
            parts[key.strip()] = value.strip()
    timestamp, signature = parts.get("t"), parts.get("v1")
    if not timestamp or not signature:
        raise ApiError(401, "INVALID_SIGNATURE", "Malformed X-Signature header")
    return timestamp, signature


def verify_signature(raw_body: bytes, header: str | None) -> None:
    timestamp, signature = _parse_signature(header)
    try:
        ts = int(timestamp)
    except ValueError:
        raise ApiError(401, "INVALID_SIGNATURE", "Signature timestamp is invalid")
    if abs(time.time() - ts) > settings.webhook_tolerance_seconds:
        raise ApiError(
            401, "STALE_WEBHOOK", "Webhook timestamp is outside the tolerance window"
        )
    expected = hmac.new(
        settings.webhook_secret.encode(),
        f"{timestamp}.".encode() + raw_body,
        hashlib.sha256,
    ).hexdigest()
    if not hmac.compare_digest(expected, signature):
        raise ApiError(401, "INVALID_SIGNATURE", "Webhook signature verification failed")


@router.post("/webhook")
async def payment_webhook(request: Request):
    # Read the exact raw bytes (signature is over them), then process
    # in the threadpool so sync DB work never blocks the event loop.
    raw_body = await request.body()
    return await run_in_threadpool(
        process_webhook, raw_body, request.headers.get("x-signature")
    )


def process_webhook(raw_body: bytes, x_signature: str | None) -> dict:
    verify_signature(raw_body, x_signature)

    try:
        event = json.loads(raw_body or b"{}")
    except json.JSONDecodeError:
        raise ApiError(422, "VALIDATION_ERROR", "Webhook body must be JSON")
    event_id = event.get("id")
    event_type = event.get("type")
    data = event.get("data") or {}
    order_id = data.get("order_id") or event.get("order_id")
    amount = data.get("amount", event.get("amount"))
    if not event_id or not event_type:
        raise ApiError(422, "VALIDATION_ERROR", "Webhook id and type are required")

    with write_lock, SessionLocal() as db:
        # Idempotency: the event id is the primary key, so a replay
        # short-circuits here and is never applied twice.
        if db.get(PaymentEvent, str(event_id)) is not None:
            order = db.get(Order, str(order_id)) if order_id else None
            return {
                "received": True,
                "duplicate": True,
                "order_id": order_id,
                "payment_status": order.payment_status if order else None,
                "status": order.status if order else None,
            }

        order = db.get(Order, str(order_id)) if order_id else None
        if order is None:
            raise ApiError(404, "NOT_FOUND", "Order not found for webhook")

        amount_value: float | None = None
        if amount is not None:
            try:
                amount_value = float(amount)
            except (TypeError, ValueError):
                raise ApiError(422, "VALIDATION_ERROR", "amount must be a number")

        if event_type == "payment.succeeded":
            if amount_value is not None and order.total > 0:
                # Accept rupees or paise denominations of the same total.
                if (
                    abs(amount_value - order.total) > 0.01
                    and abs(amount_value - order.total * 100) > 1
                ):
                    raise ApiError(
                        400,
                        "AMOUNT_MISMATCH",
                        f"Paid amount {amount_value} does not match order total {order.total}",
                    )
            if order.status != "CANCELLED":
                order.payment_status = "PAID"
        elif event_type == "payment.failed":
            if order.payment_status != "PAID":
                order.payment_status = "FAILED"
        # Unknown event types are recorded and acknowledged, not applied.

        db.add(
            PaymentEvent(
                id=str(event_id),
                order_id=order.id,
                type=str(event_type),
                amount=amount_value,
            )
        )
        db.add(
            OrderEvent(
                order_id=order.id,
                type=f"payment_{event_type.split('.')[-1]}",
                detail=f"event {event_id}",
            )
        )
        db.commit()
        db.refresh(order)
        publish_order_event(db, order, "payment_updated")
        return {
            "received": True,
            "duplicate": False,
            "order_id": order.id,
            "payment_status": order.payment_status,
            "status": order.status,
        }
