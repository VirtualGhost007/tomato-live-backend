"""Order creation (idempotent) and the order state machine.

Legal transitions:
    PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED
    PLACED / ACCEPTED / READY -> CANCELLED   (never after pickup)

Rules layered on top:
- ACCEPTED requires payment_status == PAID (mock provider webhook).
- PICKED_UP requires an assigned rider, and only that rider moves
  the order to PICKED_UP / DELIVERED.
- Repeating the current status is an idempotent no-op success, so a
  retried request never breaks a flow; skipping or going backwards
  is rejected with 409.
"""
from __future__ import annotations

import json
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from .db import write_lock
from .dispatch import enqueue_dispatch
from .errors import ApiError
from .models import Offer, Order, OrderEvent, User, utcnow
from .serializers import publish_order_event

STATUS_ALIASES = {
    "READY_FOR_PICKUP": "READY",
    "PICKEDUP": "PICKED_UP",
    "PICKED-UP": "PICKED_UP",
    "CANCELED": "CANCELLED",
    "COMPLETED": "DELIVERED",
    "COMPLETE": "DELIVERED",
}

LEGAL_NEXT: dict[str, set[str]] = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}


def normalise_status(raw: Any) -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise ApiError(422, "VALIDATION_ERROR", "status is required")
    status = raw.strip().upper().replace(" ", "_")
    status = STATUS_ALIASES.get(status, status)
    if status not in LEGAL_NEXT:
        raise ApiError(422, "VALIDATION_ERROR", f"Unknown order status: {raw}")
    return status


# ------------------------------------------------------------- creation
def _first(payload: dict, *keys: str) -> Any:
    for key in keys:
        if payload.get(key) is not None:
            return payload[key]
    return None


def _as_float(value: Any, field: str) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        raise ApiError(422, "VALIDATION_ERROR", f"{field} must be a number")


def _parse_items(raw: Any) -> list[dict]:
    if raw is None:
        return []
    if isinstance(raw, dict):
        raw = [raw]
    if not isinstance(raw, list):
        raise ApiError(422, "VALIDATION_ERROR", "items must be a list")
    items = []
    for entry in raw:
        if isinstance(entry, str):
            items.append({"name": entry, "quantity": 1, "price": 0.0})
            continue
        if not isinstance(entry, dict):
            raise ApiError(422, "VALIDATION_ERROR", "each item must be an object")
        quantity = _first(entry, "quantity", "qty", "count") or 1
        price = _first(entry, "price", "unit_price", "amount", "cost") or 0
        quantity = _as_float(quantity, "item quantity")
        price = _as_float(price, "item price")
        if quantity <= 0:
            raise ApiError(422, "VALIDATION_ERROR", "item quantity must be positive")
        if price < 0:
            raise ApiError(422, "VALIDATION_ERROR", "item price cannot be negative")
        items.append(
            {
                "name": str(
                    _first(entry, "name", "title", "item_name", "item") or "Item"
                ),
                "quantity": int(quantity) if quantity == int(quantity) else quantity,
                "price": round(price, 2),
            }
        )
    return items


def _parse_coords(payload: dict) -> tuple[float | None, float | None]:
    lat = _first(
        payload, "delivery_lat", "dropoff_lat", "customer_lat", "drop_lat", "lat"
    )
    lng = _first(
        payload,
        "delivery_lng",
        "dropoff_lng",
        "customer_lng",
        "drop_lng",
        "lng",
        "lon",
        "longitude",
    )
    for nested_key in ("delivery", "dropoff", "drop", "destination", "address"):
        nested = payload.get(nested_key)
        if isinstance(nested, dict):
            lat = lat if lat is not None else _first(nested, "lat", "latitude")
            lng = (
                lng
                if lng is not None
                else _first(nested, "lng", "lon", "longitude")
            )
    if lat is None and lng is None:
        return None, None
    if lat is None or lng is None:
        raise ApiError(
            422, "VALIDATION_ERROR", "delivery lat and lng must be sent together"
        )
    lat, lng = _as_float(lat, "delivery_lat"), _as_float(lng, "delivery_lng")
    if not (-90 <= lat <= 90 and -180 <= lng <= 180):
        raise ApiError(422, "VALIDATION_ERROR", "delivery coordinates out of range")
    return lat, lng


def create_order(
    db: Session,
    customer: User,
    payload: dict,
    idempotency_key: str | None,
) -> tuple[Order, bool]:
    """Returns (order, created). A replayed Idempotency-Key returns the
    original order instead of creating a duplicate."""
    if not isinstance(payload, dict):
        raise ApiError(422, "VALIDATION_ERROR", "Order body must be a JSON object")

    restaurant_id = _first(payload, "restaurant_id", "restaurantId", "restaurant")
    if restaurant_id is not None and isinstance(restaurant_id, dict):
        restaurant_id = restaurant_id.get("id")
    if not restaurant_id:
        raise ApiError(422, "VALIDATION_ERROR", "restaurant_id is required")

    key = idempotency_key or _first(payload, "idempotency_key", "idempotencyKey")
    key = str(key)[:200] if key else None

    with write_lock:
        if key:
            existing = db.scalar(
                select(Order).where(
                    Order.customer_id == customer.id,
                    Order.idempotency_key == key,
                )
            )
            if existing is not None:
                return existing, False

        restaurant = db.get(User, str(restaurant_id))
        if restaurant is None or restaurant.role != "restaurant":
            raise ApiError(404, "NOT_FOUND", "Restaurant not found")

        items = _parse_items(_first(payload, "items", "order_items", "cart"))
        explicit_total = _first(payload, "total", "amount", "grand_total", "total_amount")
        if explicit_total is not None:
            total = _as_float(explicit_total, "total")
            if total < 0:
                raise ApiError(422, "VALIDATION_ERROR", "total cannot be negative")
        else:
            total = round(sum(i["quantity"] * i["price"] for i in items), 2)
        if not items:
            items = [{"name": "Order", "quantity": 1, "price": round(total, 2)}]

        delivery_lat, delivery_lng = _parse_coords(payload)
        if delivery_lat is None:
            delivery_lat, delivery_lng = customer.lat, customer.lng
        address = _first(payload, "delivery_address", "address", "dropoff_address")
        if isinstance(address, dict):
            address = address.get("text") or address.get("line1")

        order = Order(
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            status="PLACED",
            payment_status="UNPAID",
            items_json=json.dumps(items),
            total=round(total, 2),
            delivery_lat=delivery_lat,
            delivery_lng=delivery_lng,
            delivery_address=str(address)[:500] if address else None,
            idempotency_key=key,
        )
        db.add(order)
        db.flush()
        db.add(OrderEvent(order_id=order.id, type="order_placed"))
        db.commit()
        db.refresh(order)
        publish_order_event(db, order, "order_placed")
        return order, True


# ---------------------------------------------------------- state machine
def _authorise_transition(order: Order, target: str, actor: User) -> None:
    if actor.role == "admin":
        return
    if target in ("ACCEPTED", "READY"):
        if actor.role != "restaurant" or actor.id != order.restaurant_id:
            raise ApiError(
                403,
                "FORBIDDEN",
                "Only the order's restaurant can accept / mark it ready",
            )
    elif target in ("PICKED_UP", "DELIVERED"):
        if actor.role != "rider" or actor.id != order.rider_id:
            raise ApiError(
                403,
                "FORBIDDEN",
                "Only the assigned rider can pick up / deliver this order",
            )
    elif target == "CANCELLED":
        allowed = (
            (actor.role == "customer" and actor.id == order.customer_id)
            or (actor.role == "restaurant" and actor.id == order.restaurant_id)
        )
        if not allowed:
            raise ApiError(
                403,
                "FORBIDDEN",
                "Only the customer or restaurant can cancel this order",
            )
    else:  # PLACED is never a target
        raise ApiError(409, "ILLEGAL_TRANSITION", "Orders cannot move back to PLACED")


def transition_order(db: Session, order: Order, raw_status: Any, actor: User) -> Order:
    target = normalise_status(raw_status)
    with write_lock:
        db.refresh(order)
        _authorise_transition(order, target, actor)

        if target == order.status:
            return order  # idempotent retry of the same transition

        if target not in LEGAL_NEXT[order.status]:
            raise ApiError(
                409,
                "ILLEGAL_TRANSITION",
                f"Cannot move order from {order.status} to {target}",
                details={"from": order.status, "to": target},
            )
        if target == "ACCEPTED" and order.payment_status != "PAID":
            raise ApiError(
                409,
                "PAYMENT_REQUIRED",
                "Order can only be accepted after payment succeeds",
            )
        if target == "PICKED_UP" and not order.rider_id:
            raise ApiError(
                409,
                "NO_RIDER_ASSIGNED",
                "Order has no assigned rider yet",
            )

        now = utcnow()
        order.status = target
        order.updated_at = now
        if target == "ACCEPTED":
            order.accepted_at = now
        elif target == "READY":
            order.ready_at = now
        elif target == "PICKED_UP":
            order.picked_up_at = now
        elif target == "DELIVERED":
            order.delivered_at = now
        elif target == "CANCELLED":
            order.cancelled_at = now
            for offer in db.scalars(
                select(Offer).where(
                    Offer.order_id == order.id, Offer.status == "PENDING"
                )
            ):
                offer.status = "CANCELLED"
                offer.responded_at = now
        db.add(
            OrderEvent(
                order_id=order.id,
                type=f"status_{target.lower()}",
                detail=f"by {actor.role} {actor.id}",
            )
        )
        db.commit()
        db.refresh(order)
        publish_order_event(db, order, "status_changed")

        if target == "READY":
            # Hand off to the async dispatch worker — never dispatch
            # inside this HTTP request.
            enqueue_dispatch(order.id)
        elif target in ("DELIVERED", "CANCELLED"):
            enqueue_dispatch()  # freed capacity may unblock waiting orders
        return order


def can_view_order(order: Order, actor: User) -> bool:
    return (
        actor.role == "admin"
        or actor.id in (order.customer_id, order.restaurant_id, order.rider_id)
    )
