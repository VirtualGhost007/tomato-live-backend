"""Response shapes + ETA computation + tracking-event builder."""
from __future__ import annotations

import json
from datetime import datetime

from sqlalchemy.orm import Session

from .events import bus
from .geo import haversine_km, travel_minutes
from .models import Order, RiderLocation, User, utcnow


def iso(value: datetime | None) -> str | None:
    return value.isoformat() + "Z" if value else None


def user_to_dict(user: User) -> dict:
    return {
        "id": user.id,
        "email": user.email,
        "name": user.name,
        "role": user.role,
        "lat": user.lat,
        "lng": user.lng,
        "capacity": user.capacity if user.role == "rider" else None,
        "online": bool(user.is_online) if user.role == "rider" else None,
        "last_seen_at": iso(user.last_seen_at),
        "created_at": iso(user.created_at),
    }


def rider_location(db: Session, rider_id: str | None) -> dict | None:
    if not rider_id:
        return None
    row = db.get(RiderLocation, rider_id)
    if row is None:
        rider = db.get(User, rider_id)
        if rider is None or rider.lat is None or rider.lng is None:
            return None
        return {"lat": rider.lat, "lng": rider.lng, "updated_at": iso(rider.last_seen_at)}
    return {"lat": row.lat, "lng": row.lng, "updated_at": iso(row.updated_at)}


def compute_eta_minutes(db: Session, order: Order) -> int | None:
    """Sensible, updating ETA from real positions and order state."""
    if order.status == "DELIVERED":
        return 0
    if order.status == "CANCELLED":
        return None
    if order.status == "PLACED":
        return 35
    if order.status == "ACCEPTED":
        return 25

    restaurant = db.get(User, order.restaurant_id)
    loc = rider_location(db, order.rider_id)
    drop = (order.delivery_lat, order.delivery_lng)

    if order.status == "PICKED_UP":
        if loc and drop[0] is not None and drop[1] is not None:
            km = haversine_km(loc["lat"], loc["lng"], drop[0], drop[1])
            return max(2, round(travel_minutes(km) + 2))
        return 12

    # READY
    if not order.rider_id or loc is None:
        return 20  # waiting for / travelling to assignment
    minutes = 5.0  # pickup handover buffer
    if restaurant is not None and restaurant.lat is not None and restaurant.lng is not None:
        minutes += travel_minutes(
            haversine_km(loc["lat"], loc["lng"], restaurant.lat, restaurant.lng)
        )
        if drop[0] is not None and drop[1] is not None:
            minutes += travel_minutes(
                haversine_km(restaurant.lat, restaurant.lng, drop[0], drop[1])
            )
    elif drop[0] is not None and drop[1] is not None:
        minutes += travel_minutes(
            haversine_km(loc["lat"], loc["lng"], drop[0], drop[1])
        )
    return max(3, round(minutes))


def order_to_dict(db: Session, order: Order) -> dict:
    try:
        items = json.loads(order.items_json or "[]")
    except json.JSONDecodeError:
        items = []
    return {
        "id": order.id,
        "status": order.status,
        "total": round(order.total, 2),
        "payment_status": order.payment_status,
        "customer_id": order.customer_id,
        "restaurant_id": order.restaurant_id,
        "rider_id": order.rider_id,
        "items": items,
        "delivery_lat": order.delivery_lat,
        "delivery_lng": order.delivery_lng,
        "delivery_address": order.delivery_address,
        "eta_minutes": compute_eta_minutes(db, order),
        "rider_location": rider_location(db, order.rider_id),
        "created_at": iso(order.created_at),
        "updated_at": iso(order.updated_at),
        "ready_at": iso(order.ready_at),
        "picked_up_at": iso(order.picked_up_at),
        "delivered_at": iso(order.delivered_at),
    }


def tracking_event(db: Session, order: Order, event_type: str, **extra) -> dict:
    event = {
        "type": event_type,
        "order_id": order.id,
        "status": order.status,
        "payment_status": order.payment_status,
        "rider_id": order.rider_id,
        "rider_location": rider_location(db, order.rider_id),
        "eta_minutes": compute_eta_minutes(db, order),
        "updated_at": iso(utcnow()),
    }
    event.update(extra)
    return event


def publish_order_event(db: Session, order: Order, event_type: str, **extra) -> None:
    if not bus.has_subscribers(order.id):
        return  # nobody tracking: skip building the event entirely
    bus.publish(order.id, tracking_event(db, order, event_type, **extra))
