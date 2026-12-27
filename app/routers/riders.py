"""Rider API: location ingestion, offers, accept (M3, M4).

Required contract:
  POST /api/riders/{id}/location
  GET  /api/riders/{id}/offers        -> {"offers": [{"offer_id", "order_id"}]}
  POST /api/riders/{id}/offers/{offer_id}/accept
"""
from __future__ import annotations

from fastapi import APIRouter, Depends
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..db import get_db, write_lock
from ..deps import get_current_user
from ..dispatch import accept_offer, enqueue_dispatch, expire_stale_offers, reject_offer
from ..errors import ApiError
from ..geo import geo_add
from ..models import Offer, Order, RiderLocation, User, utcnow
from ..serializers import iso, order_to_dict, publish_order_event

router = APIRouter(prefix="/api/riders", tags=["riders"])


class LocationIn(BaseModel):
    model_config = ConfigDict(extra="allow")
    lat: float | None = Field(default=None, ge=-90, le=90)
    lng: float | None = Field(default=None, ge=-180, le=180)
    latitude: float | None = Field(default=None, ge=-90, le=90)
    longitude: float | None = Field(default=None, ge=-180, le=180)
    location: dict | None = None

    def coords(self) -> tuple[float, float]:
        lat = self.lat if self.lat is not None else self.latitude
        lng = self.lng if self.lng is not None else self.longitude
        if (lat is None or lng is None) and isinstance(self.location, dict):
            lat = lat if lat is not None else self.location.get("lat")
            lng = lng if lng is not None else self.location.get("lng")
        if lat is None or lng is None:
            raise ApiError(422, "VALIDATION_ERROR", "lat and lng are required")
        return float(lat), float(lng)


class OnlineIn(BaseModel):
    model_config = ConfigDict(extra="allow")
    online: bool | None = None
    is_online: bool | None = None


def _authorised_rider(rider_id: str, user: User, db: Session) -> User:
    if user.role == "admin":
        rider = db.get(User, rider_id)
        if rider is None or rider.role != "rider":
            raise ApiError(404, "NOT_FOUND", "Rider not found")
        return rider
    if user.role != "rider" or user.id != rider_id:
        raise ApiError(403, "FORBIDDEN", "Riders can only act for themselves")
    return user


@router.post("/{rider_id}/location")
def update_location(
    rider_id: str,
    payload: LocationIn,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    rider = _authorised_rider(rider_id, user, db)
    lat, lng = payload.coords()
    now = utcnow()
    was_offline = not rider.is_online
    with write_lock:
        rider.lat, rider.lng = lat, lng
        rider.is_online = True
        rider.last_seen_at = now
        location = db.get(RiderLocation, rider.id)
        if location is None:
            db.add(RiderLocation(rider_id=rider.id, lat=lat, lng=lng, updated_at=now))
        else:
            location.lat, location.lng, location.updated_at = lat, lng, now
        db.commit()
        geo_add(rider.id, lat, lng)  # Redis GEO when configured

        # Push live position + fresh ETA to every customer this rider
        # is currently delivering for.
        active_orders = db.scalars(
            select(Order).where(
                Order.rider_id == rider.id,
                Order.status.in_(("READY", "PICKED_UP")),
            )
        ).all()
        for order in active_orders:
            publish_order_event(db, order, "rider_location")

    # Only a rider coming back online can unblock waiting orders
    # immediately; routine pings rely on the 1s sweeper retry, so a
    # ping storm never floods the dispatch queue. Either way the
    # worker (not this request) does the actual offering.
    if was_offline:
        enqueue_dispatch()
    return {
        "rider_id": rider.id,
        "lat": lat,
        "lng": lng,
        "online": True,
        "updated_at": iso(now),
    }


@router.post("/{rider_id}/status")
def set_online(
    rider_id: str,
    payload: OnlineIn,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    rider = _authorised_rider(rider_id, user, db)
    online = payload.online if payload.online is not None else payload.is_online
    if online is None:
        raise ApiError(422, "VALIDATION_ERROR", "online (bool) is required")
    with write_lock:
        rider.is_online = bool(online)
        rider.last_seen_at = utcnow()
        db.commit()
    if online:
        enqueue_dispatch()
    return {"rider_id": rider.id, "online": bool(online)}


@router.get("/{rider_id}/offers")
def list_offers(
    rider_id: str,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    rider = _authorised_rider(rider_id, user, db)
    expire_stale_offers(db)
    offers = db.scalars(
        select(Offer)
        .where(Offer.rider_id == rider.id, Offer.status == "PENDING")
        .order_by(Offer.created_at)
    ).all()
    return {
        "offers": [
            {
                "offer_id": offer.id,
                "order_id": offer.order_id,
                "distance_km": offer.distance_km,
                "expires_at": iso(offer.expires_at),
                "created_at": iso(offer.created_at),
            }
            for offer in offers
        ]
    }


@router.post("/{rider_id}/offers/{offer_id}/accept")
def accept(
    rider_id: str,
    offer_id: str,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    rider = _authorised_rider(rider_id, user, db)
    order = accept_offer(rider, offer_id)
    body = order_to_dict(db, order)
    body["offer_id"] = offer_id
    body["offer_status"] = "ACCEPTED"
    return body


@router.post("/{rider_id}/offers/{offer_id}/reject")
def reject(
    rider_id: str,
    offer_id: str,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    rider = _authorised_rider(rider_id, user, db)
    offer = reject_offer(rider, offer_id)
    return {"offer_id": offer.id, "order_id": offer.order_id, "status": "REJECTED"}
