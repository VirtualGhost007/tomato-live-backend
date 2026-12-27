"""Automated-test hooks (exact contract from the brief).

Enabled only when EVAL_MODE=true (or ENABLE_EVAL_ACTORS=true) is set
on the deployment; otherwise this endpoint does not exist (404).

  POST /api/eval/actors
  {"riders": n, "restaurants": n, "customers": n,
   "near": {"lat": ..., "lng": ...}, "rider_capacity": 2}
  -> {"riders": [{"id", "token", "capacity"}],
      "restaurants": [{"id", "token"}],
      "customers": [{"id", "token"}]}

Riders are seeded online around ``near`` (small deterministic jitter
so nearest-rider ordering is meaningful) with a fresh location ping,
restaurants sit at ``near`` and customers just around it, so a test
can place an order and immediately exercise dispatch.
"""
from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.orm import Session

from ..config import settings
from ..db import get_db, write_lock
from ..errors import ApiError
from ..geo import geo_add
from ..models import RiderLocation, User, utcnow
from ..security import create_token

router = APIRouter(prefix="/api/eval", tags=["eval"])


class NearIn(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class EvalActorsIn(BaseModel):
    model_config = ConfigDict(extra="allow")
    riders: int = Field(default=0, ge=0, le=1000)
    restaurants: int = Field(default=0, ge=0, le=1000)
    customers: int = Field(default=0, ge=0, le=1000)
    near: NearIn | None = None
    rider_capacity: int | None = Field(default=None, ge=1, le=10)
    capacity: int | None = Field(default=None, ge=1, le=10)


def _jitter(index: int) -> tuple[float, float]:
    """Deterministic offsets in a grid centred on ``near`` (~150 m
    steps), so seeded riders surround the restaurant at varied,
    realistic distances."""
    x = (index % 7) - 3
    y = ((index // 7) % 7) - 3
    ring = index // 49
    return (x + ring) * 0.0015, (y + ring) * 0.0015


@router.post("/actors")
def create_actors(
    payload: EvalActorsIn, db: Session = Depends(get_db)
):
    if not settings.eval_mode:
        raise ApiError(404, "NOT_FOUND", "Eval actors are not enabled")
    near = payload.near or NearIn(lat=28.6139, lng=77.2090)
    capacity = payload.rider_capacity or payload.capacity or settings.default_rider_capacity
    batch = uuid.uuid4().hex[:8]
    now = utcnow()

    riders: list[User] = []
    restaurants: list[User] = []
    customers: list[User] = []

    with write_lock:
        for i in range(payload.riders):
            d_lat, d_lng = _jitter(i)
            rider = User(
                email=f"eval-rider-{batch}-{i}@tomato.local",
                name=f"Eval Rider {i}",
                role="rider",
                lat=near.lat + d_lat,
                lng=near.lng + d_lng,
                capacity=capacity,
                is_online=True,
                last_seen_at=now,
            )
            db.add(rider)
            riders.append(rider)
        for i in range(payload.restaurants):
            restaurant = User(
                email=f"eval-restaurant-{batch}-{i}@tomato.local",
                name=f"Eval Restaurant {i}",
                role="restaurant",
                lat=near.lat,
                lng=near.lng,
            )
            db.add(restaurant)
            restaurants.append(restaurant)
        for i in range(payload.customers):
            d_lat, d_lng = _jitter(i + 3)
            customer = User(
                email=f"eval-customer-{batch}-{i}@tomato.local",
                name=f"Eval Customer {i}",
                role="customer",
                lat=near.lat + 0.01 + d_lat,
                lng=near.lng + 0.01 + d_lng,
            )
            db.add(customer)
            customers.append(customer)
        db.flush()
        for rider in riders:
            db.add(
                RiderLocation(
                    rider_id=rider.id, lat=rider.lat, lng=rider.lng, updated_at=now
                )
            )
        db.commit()
        for rider in riders:
            geo_add(rider.id, rider.lat, rider.lng)

    # Long-lived tokens: a full simulator run must never hit expiry.
    return {
        "riders": [
            {
                "id": r.id,
                "token": create_token(r, expires_minutes=60 * 24 * 7),
                "capacity": r.capacity,
            }
            for r in riders
        ],
        "restaurants": [
            {"id": r.id, "token": create_token(r, expires_minutes=60 * 24 * 7)}
            for r in restaurants
        ],
        "customers": [
            {"id": c.id, "token": create_token(c, expires_minutes=60 * 24 * 7)}
            for c in customers
        ],
    }
