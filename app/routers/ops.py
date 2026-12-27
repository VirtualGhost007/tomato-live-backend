"""Ops visibility: surge factor + dispatch metrics (bonus)."""
from __future__ import annotations

from datetime import timedelta

from fastapi import APIRouter, Depends
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from ..config import settings
from ..db import get_db
from ..deps import get_current_user, require_roles
from ..dispatch import surge_factor
from ..models import Offer, Order, User, utcnow

router = APIRouter(prefix="/api", tags=["ops"])


@router.get("/dispatch/surge")
def surge(
    _user: User = Depends(get_current_user), db: Session = Depends(get_db)
):
    factor = surge_factor(db)
    # Surge-aware pricing signal: 1.0x normally, rising with demand
    # pressure, capped so it stays sane.
    multiplier = round(min(2.5, 1.0 + max(0.0, factor - 0.5)), 2)
    return {
        "surge_factor": factor,
        "surge_multiplier": multiplier,
        "waiting_orders": db.scalar(
            select(func.count())
            .select_from(Order)
            .where(Order.status == "READY", Order.rider_id.is_(None))
        )
        or 0,
    }


@router.get("/ops/metrics")
def metrics(
    _user: User = Depends(require_roles("admin")),
    db: Session = Depends(get_db),
):
    cutoff = utcnow() - timedelta(seconds=settings.rider_offline_seconds)
    by_status = {
        status: count
        for status, count in db.execute(
            select(Order.status, func.count()).group_by(Order.status)
        )
    }
    return {
        "orders_by_status": by_status,
        "online_riders": db.scalar(
            select(func.count())
            .select_from(User)
            .where(
                User.role == "rider",
                User.is_online.is_(True),
                User.last_seen_at >= cutoff,
            )
        )
        or 0,
        "pending_offers": db.scalar(
            select(func.count())
            .select_from(Offer)
            .where(Offer.status == "PENDING")
        )
        or 0,
        "surge_factor": surge_factor(db),
        "offer_ttl_seconds": settings.offer_ttl_seconds,
        "rider_offline_seconds": settings.rider_offline_seconds,
        "dispatch_radius_km": settings.dispatch_radius_km,
    }
