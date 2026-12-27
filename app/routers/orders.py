"""Order API + SSE live tracking (M2, M5).

Required contract:
  POST /api/orders                 (Idempotency-Key header)
  POST /api/orders/{id}/status
  GET  /api/orders/{id}/track      (Server-Sent Events)
"""
from __future__ import annotations

import asyncio
import json

from fastapi import APIRouter, Body, Depends, Header, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..db import SessionLocal, get_db
from ..deps import get_current_user, require_roles
from ..errors import ApiError
from ..events import bus
from ..models import Order, User
from ..order_service import can_view_order, create_order, transition_order
from ..serializers import order_to_dict, tracking_event

router = APIRouter(prefix="/api/orders", tags=["orders"])


class StatusIn(BaseModel):
    model_config = ConfigDict(extra="allow")
    status: str | None = None
    new_status: str | None = None
    to_status: str | None = None
    state: str | None = None

    def target(self) -> str | None:
        return self.status or self.new_status or self.to_status or self.state


def _get_order_or_404(db: Session, order_id: str) -> Order:
    order = db.get(Order, order_id)
    if order is None:
        raise ApiError(404, "NOT_FOUND", "Order not found")
    return order


@router.post("", status_code=201)
def place_order(
    payload: dict = Body(
        ...,
        examples=[
            {
                "restaurant_id": "<restaurant id>",
                "items": [{"name": "Paneer Tikka", "quantity": 1, "price": 299}],
                "delivery_lat": 28.6139,
                "delivery_lng": 77.209,
                "delivery_address": "Connaught Place, New Delhi",
            }
        ],
    ),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    user: User = Depends(require_roles("customer", "admin")),
    db: Session = Depends(get_db),
):
    customer = user
    if user.role == "admin" and payload.get("customer_id"):
        customer = db.get(User, str(payload["customer_id"]))
        if customer is None or customer.role != "customer":
            raise ApiError(404, "NOT_FOUND", "Customer not found")
    order, created = create_order(db, customer, payload, idempotency_key)
    body = order_to_dict(db, order)
    if not created:
        return JSONResponse(
            status_code=200, content=body, headers={"Idempotent-Replay": "true"}
        )
    return body


@router.get("")
def list_orders(
    status: str | None = None,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    query = select(Order).order_by(Order.created_at.desc()).limit(200)
    if user.role == "customer":
        query = query.where(Order.customer_id == user.id)
    elif user.role == "restaurant":
        query = query.where(Order.restaurant_id == user.id)
    elif user.role == "rider":
        query = query.where(Order.rider_id == user.id)
    if status:
        query = query.where(Order.status == status.upper())
    orders = db.scalars(query).all()
    return {"orders": [order_to_dict(db, o) for o in orders]}


@router.get("/{order_id}")
def get_order(
    order_id: str,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    order = _get_order_or_404(db, order_id)
    if not can_view_order(order, user):
        raise ApiError(403, "FORBIDDEN", "You cannot view this order")
    return order_to_dict(db, order)


@router.post("/{order_id}/status")
def update_order_status(
    order_id: str,
    payload: StatusIn,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    order = _get_order_or_404(db, order_id)
    order = transition_order(db, order, payload.target(), user)
    return order_to_dict(db, order)


@router.get("/{order_id}/track")
async def track_order(
    order_id: str,
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    """SSE stream: an immediate snapshot, then a live event on every
    status change, rider assignment and rider location ping, each
    carrying rider location + a recomputed ETA. Heartbeat comments
    keep proxies from closing idle connections."""
    order = _get_order_or_404(db, order_id)
    if not can_view_order(order, user):
        raise ApiError(403, "FORBIDDEN", "You cannot track this order")

    queue = bus.subscribe(order_id)

    async def stream():
        try:
            with SessionLocal() as session:
                current = session.get(Order, order_id)
                snapshot = tracking_event(session, current, "snapshot")
            yield f"event: snapshot\ndata: {json.dumps(snapshot)}\n\n"
            if snapshot["status"] in ("DELIVERED", "CANCELLED"):
                return
            while True:
                if await request.is_disconnected():
                    break
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15)
                except asyncio.TimeoutError:
                    yield ": heartbeat\n\n"
                    continue
                yield f"event: {event.get('type', 'update')}\ndata: {json.dumps(event)}\n\n"
                if event.get("status") in ("DELIVERED", "CANCELLED"):
                    break
        finally:
            bus.unsubscribe(order_id, queue)

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
