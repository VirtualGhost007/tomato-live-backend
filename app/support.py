"""AI support (M7): grounded answers via tool calls over real data.

The support agent never invents a status. It answers by calling
tools — ``get_order_status``, ``get_rider_location``, ``get_eta``,
``classify_delay`` — each of which reads the live database, and the
response includes the tool calls it made plus the facts they
returned, so every sentence in the answer is traceable. The
reasoning layer is deterministic (no external LLM dependency, so it
works in any deployment); the tool boundary is exactly where an LLM
with function-calling would plug in.
"""
from __future__ import annotations

from datetime import timedelta

from sqlalchemy.orm import Session

from .geo import haversine_km
from .models import Order, User, utcnow
from .serializers import compute_eta_minutes, rider_location

# --------------------------------------------------------------- tools
def tool_get_order_status(db: Session, order: Order) -> dict:
    return {
        "order_id": order.id,
        "status": order.status,
        "payment_status": order.payment_status,
        "rider_assigned": order.rider_id is not None,
        "placed_at": order.created_at.isoformat() + "Z",
        "ready_at": order.ready_at.isoformat() + "Z" if order.ready_at else None,
        "picked_up_at": (
            order.picked_up_at.isoformat() + "Z" if order.picked_up_at else None
        ),
    }


def tool_get_rider_location(db: Session, order: Order) -> dict:
    loc = rider_location(db, order.rider_id)
    result: dict = {"rider_id": order.rider_id, "location": loc}
    if loc and order.delivery_lat is not None and order.delivery_lng is not None:
        result["distance_to_customer_km"] = round(
            haversine_km(
                loc["lat"], loc["lng"], order.delivery_lat, order.delivery_lng
            ),
            2,
        )
    restaurant = db.get(User, order.restaurant_id)
    if loc and restaurant is not None and restaurant.lat is not None:
        result["distance_to_restaurant_km"] = round(
            haversine_km(loc["lat"], loc["lng"], restaurant.lat, restaurant.lng),
            2,
        )
    return result


def tool_get_eta(db: Session, order: Order) -> dict:
    return {"eta_minutes": compute_eta_minutes(db, order)}


def tool_classify_delay(db: Session, order: Order) -> dict:
    """Classify the current bottleneck from real timestamps/positions."""
    now = utcnow()
    age_minutes = (now - order.created_at).total_seconds() / 60
    eta = compute_eta_minutes(db, order)
    evidence = {
        "order_age_minutes": round(age_minutes, 1),
        "eta_minutes": eta,
        "status": order.status,
    }

    if order.status == "DELIVERED":
        reason, label = "none", "Order already delivered"
    elif order.status == "CANCELLED":
        reason, label = "cancelled", "Order was cancelled"
    elif order.status == "PLACED" and order.payment_status != "PAID":
        reason, label = "payment_pending", "Waiting for payment to succeed"
    elif order.status in ("PLACED", "ACCEPTED"):
        reason, label = (
            "restaurant_preparation",
            "Restaurant is still preparing the food",
        )
        if order.accepted_at:
            evidence["preparing_for_minutes"] = round(
                (now - order.accepted_at).total_seconds() / 60, 1
            )
    elif order.status == "READY" and not order.rider_id:
        reason, label = (
            "rider_assignment",
            "Food is ready; waiting for a nearby rider to accept",
        )
        if order.ready_at:
            evidence["waiting_for_rider_minutes"] = round(
                (now - order.ready_at).total_seconds() / 60, 1
            )
    elif order.status == "READY":
        loc = rider_location(db, order.rider_id)
        stale = False
        if loc and loc.get("updated_at"):
            from datetime import datetime

            updated = datetime.fromisoformat(loc["updated_at"].rstrip("Z"))
            stale = now - updated > timedelta(seconds=60)
            evidence["rider_location_age_seconds"] = round(
                (now - updated).total_seconds()
            )
        if stale:
            reason, label = (
                "rider_location_stale",
                "Assigned rider's location has gone stale (no ping for 60s+)",
            )
        else:
            reason, label = (
                "rider_en_route_to_restaurant",
                "Rider is on the way to the restaurant for pickup",
            )
    else:  # PICKED_UP
        if age_minutes > 45 or (eta is not None and eta > 25):
            reason, label = (
                "rider_delivery_delay",
                "Rider has picked up but delivery is taking longer than usual",
            )
        else:
            reason, label = (
                "rider_en_route_to_customer",
                "Rider is on the way to the customer",
            )

    is_late = age_minutes > 45 and order.status not in ("DELIVERED", "CANCELLED")
    return {
        "delay_reason": reason,
        "delay_label": label,
        "is_late": is_late,
        "evidence": evidence,
    }


TOOLS = {
    "get_order_status": tool_get_order_status,
    "get_rider_location": tool_get_rider_location,
    "get_eta": tool_get_eta,
    "classify_delay": tool_classify_delay,
}


# ---------------------------------------------------------------- agent
def answer_support_question(db: Session, order: Order, question: str) -> dict:
    q = (question or "").lower()
    wants_why = any(
        phrase in q
        for phrase in ("why", "late", "delay", "slow", "taking so long", "der")
    )

    tool_calls = []
    facts: dict = {}
    for name in ("get_order_status", "get_rider_location", "get_eta"):
        result = TOOLS[name](db, order)
        tool_calls.append({"tool": name, "result": result})
        facts[name] = result
    delay = None
    if wants_why or order.status not in ("DELIVERED",):
        delay = TOOLS["classify_delay"](db, order)
        tool_calls.append({"tool": "classify_delay", "result": delay})

    status = facts["get_order_status"]["status"]
    eta = facts["get_eta"]["eta_minutes"]
    rider_loc = facts["get_rider_location"]

    sentences = [f"Your order is currently {status}."]
    if status == "PLACED" and order.payment_status != "PAID":
        sentences.append("Payment has not succeeded yet, so the restaurant cannot accept it.")
    elif status == "ACCEPTED":
        sentences.append("The restaurant has accepted it and is preparing your food.")
    elif status == "READY" and not order.rider_id:
        sentences.append("Your food is ready and we are assigning the nearest available rider.")
    elif status == "READY" and order.rider_id:
        dist = rider_loc.get("distance_to_restaurant_km")
        sentences.append(
            "A rider has been assigned and is heading to the restaurant"
            + (f" (about {dist} km away)." if dist is not None else ".")
        )
    elif status == "PICKED_UP":
        dist = rider_loc.get("distance_to_customer_km")
        sentences.append(
            "Your rider has picked up the order and is on the way to you"
            + (f" (about {dist} km away)." if dist is not None else ".")
        )
    elif status == "DELIVERED":
        sentences.append("It has been delivered. Enjoy your meal!")
    elif status == "CANCELLED":
        sentences.append("This order was cancelled.")

    if eta is not None and status not in ("DELIVERED", "CANCELLED"):
        sentences.append(f"Estimated delivery in about {eta} minutes.")
    if wants_why and delay is not None:
        sentences.append(f"Reason: {delay['delay_label']}.")

    return {
        "answer": " ".join(sentences),
        "order_id": order.id,
        "status": status,
        "eta_minutes": eta,
        "rider_location": rider_loc.get("location"),
        "delay_reason": delay["delay_reason"] if delay else None,
        "is_late": delay["is_late"] if delay else False,
        "grounded": True,
        "tool_calls": tool_calls,
    }
