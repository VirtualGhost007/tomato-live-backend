"""Async dispatch worker.

Architecture rule from the brief: dispatch never runs inside an HTTP
request. HTTP handlers only enqueue work (``enqueue_dispatch``); a
single background worker task drains the queue and runs
``dispatch_waiting_orders``. A sweeper task wakes every second to
expire offers (30 s), mark silent riders offline (60 s) and retry
orders that are READY but still unassigned.

Why double assignment cannot happen:
1. The worker is a single consumer, and every dispatch / accept /
   status mutation additionally runs under ``write_lock`` inside a DB
   transaction — check-then-write can never interleave.
2. A partial unique index allows only one PENDING offer per order.
3. Accepting performs a conditional UPDATE
   (``... WHERE rider_id IS NULL``); if it touches 0 rows the accept
   is rejected, so even a second app instance could not double-assign.
4. Capacity is reserved at offer time: a rider's load counts both
   assigned orders (READY/PICKED_UP) and outstanding PENDING offers,
   so parallel dispatch can never offer a rider more than capacity.

Bonus features living here:
- Batching: a rider already carrying an order from the same
  restaurant to a nearby drop-off gets a small score bonus, so two
  orders on one route tend to land on the same rider.
- Surge-aware assignment: the surge factor (waiting orders vs free
  rider capacity) is computed every sweep; under surge the score
  leans harder on free capacity so load spreads instead of piling
  onto the single nearest rider.
"""
from __future__ import annotations

import asyncio
from collections import defaultdict
from datetime import timedelta

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from .config import settings
from .db import SessionLocal, write_lock
from .errors import ApiError
from .geo import bounding_box, geo_search_ids, haversine_km
from .models import Offer, Order, OrderEvent, User, utcnow
from .serializers import publish_order_event

_queue: asyncio.Queue | None = None
_loop: asyncio.AbstractEventLoop | None = None
_worker_task: asyncio.Task | None = None
_sweeper_task: asyncio.Task | None = None

ACTIVE_STATUSES = ("READY", "PICKED_UP")


# ------------------------------------------------------------------ queue
def enqueue_dispatch(order_id: str | None = None) -> None:
    """Non-blocking hand-off from HTTP handlers to the worker."""
    if _queue is None or _loop is None:
        return
    item = order_id or "__sweep__"
    try:
        _loop.call_soon_threadsafe(_queue.put_nowait, item)
    except RuntimeError:
        pass  # loop closing during shutdown


async def _worker() -> None:
    assert _queue is not None
    while True:
        first = await _queue.get()
        # Briefly collect a burst (e.g. 300 orders turning READY at
        # once) so one sweep handles all of it instead of the worker
        # repeatedly grabbing the write lock mid-burst.
        await asyncio.sleep(0.05)
        items = [first]
        while not _queue.empty() and len(items) < 5000:
            items.append(_queue.get_nowait())
        try:
            # Sync DB work runs in the threadpool, never on the event
            # loop that serves HTTP + SSE.
            from starlette.concurrency import run_in_threadpool

            if "__sweep__" in items or len(items) > 20:
                await run_in_threadpool(dispatch_waiting_orders)
            else:
                await run_in_threadpool(
                    dispatch_waiting_orders,
                    order_ids=list(dict.fromkeys(items)),
                )
        except Exception:  # worker must never die on one bad sweep
            import logging

            logging.getLogger("tomato.dispatch").exception("dispatch sweep failed")
        finally:
            for _ in items:
                _queue.task_done()


async def _sweeper() -> None:
    from starlette.concurrency import run_in_threadpool

    while True:
        await asyncio.sleep(1.0)
        try:
            changed = await run_in_threadpool(expire_stale_offers)
            await run_in_threadpool(mark_silent_riders_offline)
            if changed or await run_in_threadpool(_has_waiting_orders):
                enqueue_dispatch()
        except Exception:
            import logging

            logging.getLogger("tomato.dispatch").exception("sweeper failed")


def start_dispatch() -> None:
    global _queue, _loop, _worker_task, _sweeper_task
    _loop = asyncio.get_running_loop()
    _queue = asyncio.Queue()
    _worker_task = asyncio.create_task(_worker())
    _sweeper_task = asyncio.create_task(_sweeper())


async def stop_dispatch() -> None:
    for task in (_worker_task, _sweeper_task):
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass


def _has_waiting_orders() -> bool:
    with SessionLocal() as db:
        pending_order_ids = select(Offer.order_id).where(Offer.status == "PENDING")
        return (
            db.scalar(
                select(func.count())
                .select_from(Order)
                .where(
                    Order.status == "READY",
                    Order.rider_id.is_(None),
                    Order.id.not_in(pending_order_ids),
                )
            )
            or 0
        ) > 0


# --------------------------------------------------------------- lifecycle
def expire_stale_offers(db: Session | None = None) -> list[str]:
    """Expire PENDING offers past their TTL. Returns affected order ids."""
    own_session = db is None
    db = db or SessionLocal()
    try:
        with write_lock:
            now = utcnow()
            stale = db.scalars(
                select(Offer).where(
                    Offer.status == "PENDING", Offer.expires_at <= now
                )
            ).all()
            order_ids = []
            for offer in stale:
                offer.status = "EXPIRED"
                offer.responded_at = now
                order_ids.append(offer.order_id)
                db.add(
                    OrderEvent(
                        order_id=offer.order_id,
                        type="offer_expired",
                        detail=f"rider {offer.rider_id} did not accept in time",
                    )
                )
            if stale:
                db.commit()
            return order_ids
    finally:
        if own_session:
            db.close()


def mark_silent_riders_offline() -> int:
    cutoff = utcnow() - timedelta(seconds=settings.rider_offline_seconds)
    with write_lock, SessionLocal() as db:
        silent = db.scalars(
            select(User).where(
                User.role == "rider",
                User.is_online.is_(True),
                User.last_seen_at.is_not(None),
                User.last_seen_at < cutoff,
            )
        ).all()
        for rider in silent:
            rider.is_online = False
        if silent:
            db.commit()
        return len(silent)


# ---------------------------------------------------------------- dispatch
def surge_factor(db: Session) -> float:
    """Waiting READY orders per unit of free rider capacity."""
    now = utcnow()
    cutoff = now - timedelta(seconds=settings.rider_offline_seconds)
    waiting = (
        db.scalar(
            select(func.count())
            .select_from(Order)
            .where(Order.status == "READY", Order.rider_id.is_(None))
        )
        or 0
    )
    riders = db.scalars(
        select(User).where(
            User.role == "rider",
            User.is_online.is_(True),
            User.last_seen_at >= cutoff,
        )
    ).all()
    loads = _rider_loads(db)
    free_capacity = sum(
        max(0, r.capacity - loads.get(r.id, 0)) for r in riders
    )
    if free_capacity == 0:
        return float(waiting) if waiting else 0.0
    return round(waiting / free_capacity, 3)


def _rider_loads(db: Session) -> dict[str, int]:
    """Assigned orders + outstanding offers per rider (capacity used)."""
    loads: dict[str, int] = defaultdict(int)
    for rider_id, count in db.execute(
        select(Order.rider_id, func.count())
        .where(Order.status.in_(ACTIVE_STATUSES), Order.rider_id.is_not(None))
        .group_by(Order.rider_id)
    ):
        loads[rider_id] += count
    for rider_id, count in db.execute(
        select(Offer.rider_id, func.count())
        .where(Offer.status == "PENDING")
        .group_by(Offer.rider_id)
    ):
        loads[rider_id] += count
    return loads


def dispatch_waiting_orders(order_ids: list[str] | None = None) -> list[dict]:
    """Offer every waiting READY order to its best available rider.

    Runs only in the worker (or tests). Returns created offers.
    """
    created: list[dict] = []
    with write_lock, SessionLocal() as db:
        now = utcnow()
        expire_stale_offers(db)

        query = select(Order).where(
            Order.status == "READY", Order.rider_id.is_(None)
        )
        if order_ids:
            query = query.where(Order.id.in_(order_ids))
        waiting = db.scalars(query.order_by(Order.created_at)).all()
        if not waiting:
            db.commit()
            return created

        pending_order_ids = set(
            db.scalars(
                select(Offer.order_id).where(Offer.status == "PENDING")
            ).all()
        )
        waiting = [o for o in waiting if o.id not in pending_order_ids]
        if not waiting:
            db.commit()
            return created

        restaurant_ids = {o.restaurant_id for o in waiting}
        restaurants: dict[str, User | None] = {
            user.id: user
            for user in db.scalars(
                select(User).where(User.id.in_(restaurant_ids))
            ).all()
        }

        # Candidate riders: online, seen within the offline window,
        # inside a bounding box around the waiting restaurants.
        cutoff = now - timedelta(seconds=settings.rider_offline_seconds)
        rider_query = select(User).where(
            User.role == "rider",
            User.is_online.is_(True),
            User.last_seen_at >= cutoff,
            User.lat.is_not(None),
            User.lng.is_not(None),
        )
        coords = [
            (r.lat, r.lng)
            for r in restaurants.values()
            if r is not None and r.lat is not None and r.lng is not None
        ]
        if coords:
            radius = settings.dispatch_radius_km
            min_lat = min(bounding_box(lat, lng, radius)[0] for lat, lng in coords)
            max_lat = max(bounding_box(lat, lng, radius)[1] for lat, lng in coords)
            min_lng = min(bounding_box(lat, lng, radius)[2] for lat, lng in coords)
            max_lng = max(bounding_box(lat, lng, radius)[3] for lat, lng in coords)
            rider_query = rider_query.where(
                User.lat.between(min_lat, max_lat),
                User.lng.between(min_lng, max_lng),
            )
        riders = db.scalars(rider_query).all()
        if not riders:
            db.commit()
            return created

        loads = _rider_loads(db)
        free_capacity = sum(
            max(0, r.capacity - loads.get(r.id, 0)) for r in riders
        )
        if free_capacity == 0:
            # Every rider is full (assigned + offered). Bail out fast
            # instead of scanning candidates for every waiting order;
            # the sweeper retries when capacity frees up.
            db.commit()
            return created

        # Riders who already let this order expire / rejected it are
        # skipped for a cooldown so the offer moves to the next rider.
        cooldown_start = now - timedelta(
            seconds=settings.offer_retry_cooldown_seconds
        )
        excluded: dict[str, set[str]] = defaultdict(set)
        for offer in db.scalars(
            select(Offer).where(
                Offer.order_id.in_([o.id for o in waiting]),
                Offer.status.in_(("EXPIRED", "REJECTED")),
                Offer.responded_at >= cooldown_start,
            )
        ):
            excluded[offer.order_id].add(offer.rider_id)

        # Active orders per rider, for the batching bonus.
        active_by_rider: dict[str, list[Order]] = defaultdict(list)
        for active in db.scalars(
            select(Order).where(
                Order.status.in_(ACTIVE_STATUSES),
                Order.rider_id.is_not(None),
            )
        ):
            active_by_rider[active.rider_id].append(active)

        # Surge = waiting orders per unit of free capacity, computed
        # from data already loaded (no extra queries in the hot path).
        surge = len(waiting) / free_capacity if free_capacity else 0.0
        # Under surge, spread load: free capacity matters more.
        load_penalty = 0.05 if surge < 1 else 0.35

        geo_cache: dict[tuple[float, float], set[str] | None] = {}
        events: list[tuple[Order, dict]] = []
        for order in waiting:
            restaurant = restaurants.get(order.restaurant_id)
            origin_lat = (
                restaurant.lat
                if restaurant is not None and restaurant.lat is not None
                else order.delivery_lat
            )
            origin_lng = (
                restaurant.lng
                if restaurant is not None and restaurant.lng is not None
                else order.delivery_lng
            )
            if origin_lat is None or origin_lng is None:
                continue

            geo_key = (round(origin_lat, 4), round(origin_lng, 4))
            if geo_key not in geo_cache:
                geo_cache[geo_key] = geo_search_ids(
                    origin_lat, origin_lng, settings.dispatch_radius_km
                )
            geo_ids = geo_cache[geo_key]

            best: tuple[float, User, float] | None = None
            for rider in riders:
                if rider.id in excluded.get(order.id, set()):
                    continue
                if loads.get(rider.id, 0) >= rider.capacity:
                    continue  # capacity is a hard cap, offers included
                if geo_ids is not None and rider.id not in geo_ids:
                    continue
                distance = haversine_km(
                    origin_lat, origin_lng, rider.lat, rider.lng
                )
                if distance > settings.dispatch_radius_km:
                    continue
                score = distance + load_penalty * loads.get(rider.id, 0)
                # Batching bonus: same restaurant, nearby drop-off.
                for other in active_by_rider.get(rider.id, []):
                    if other.restaurant_id != order.restaurant_id:
                        continue
                    if (
                        other.delivery_lat is not None
                        and order.delivery_lat is not None
                        and haversine_km(
                            other.delivery_lat,
                            other.delivery_lng,
                            order.delivery_lat,
                            order.delivery_lng,
                        )
                        <= 2.0
                    ):
                        score -= 0.5
                        break
                if best is None or score < best[0]:
                    best = (score, rider, distance)

            if best is None:
                continue
            _score, rider, distance = best
            offer = Offer(
                order_id=order.id,
                rider_id=rider.id,
                status="PENDING",
                distance_km=round(distance, 3),
                expires_at=now + timedelta(seconds=settings.offer_ttl_seconds),
            )
            db.add(offer)
            db.flush()  # partial unique index fires here if raced
            loads[rider.id] = loads.get(rider.id, 0) + 1
            db.add(
                OrderEvent(
                    order_id=order.id,
                    type="offer_created",
                    detail=f"offered to rider {rider.id} at {distance:.2f} km",
                )
            )
            created.append(
                {
                    "offer_id": offer.id,
                    "order_id": order.id,
                    "rider_id": rider.id,
                    "distance_km": offer.distance_km,
                    "expires_at": offer.expires_at.isoformat() + "Z",
                }
            )
            events.append((order, {"offer_id": offer.id, "rider_id": rider.id}))

        db.commit()
        for order, extra in events:
            publish_order_event(db, order, "offer_created", **extra)
    return created


# ------------------------------------------------------------- offer actions
def accept_offer(rider: User, offer_id: str) -> Order:
    """Atomically assign the order to this rider, or reject cleanly.

    A late accept (after the 30 s TTL) is rejected with 409 and the
    order is re-queued for the next rider — the rider who was too
    slow never silently steals an order that has moved on.
    """
    with write_lock, SessionLocal() as db:
        offer = db.get(Offer, offer_id)
        if offer is None or offer.rider_id != rider.id:
            raise ApiError(404, "NOT_FOUND", "Offer not found for this rider")
        now = utcnow()
        if offer.status == "PENDING" and offer.expires_at <= now:
            offer.status = "EXPIRED"
            offer.responded_at = now
            db.commit()
            enqueue_dispatch(offer.order_id)
            raise ApiError(
                409,
                "OFFER_EXPIRED",
                "This offer expired and the order has moved to the next rider",
            )
        if offer.status != "PENDING":
            raise ApiError(
                409, "OFFER_NOT_PENDING", f"Offer is already {offer.status}"
            )

        order = db.get(Order, offer.order_id)
        if order is None or order.status != "READY" or order.rider_id is not None:
            offer.status = "CANCELLED"
            offer.responded_at = now
            db.commit()
            raise ApiError(
                409, "ORDER_NOT_AVAILABLE", "Order is no longer awaiting a rider"
            )

        active = (
            db.scalar(
                select(func.count())
                .select_from(Order)
                .where(
                    Order.rider_id == rider.id,
                    Order.status.in_(ACTIVE_STATUSES),
                )
            )
            or 0
        )
        if active >= rider.capacity:
            raise ApiError(
                409,
                "RIDER_AT_CAPACITY",
                "Rider already carries the maximum number of orders",
            )

        # Conditional update: the final guard against double assignment.
        result = db.execute(
            update(Order)
            .where(Order.id == order.id, Order.rider_id.is_(None))
            .values(rider_id=rider.id, updated_at=now)
        )
        if result.rowcount != 1:
            db.rollback()
            raise ApiError(
                409, "ORDER_NOT_AVAILABLE", "Order was just assigned to another rider"
            )

        offer.status = "ACCEPTED"
        offer.responded_at = now
        # No other pending offer should exist, but cancel defensively.
        for other in db.scalars(
            select(Offer).where(
                Offer.order_id == order.id,
                Offer.status == "PENDING",
                Offer.id != offer.id,
            )
        ):
            other.status = "CANCELLED"
            other.responded_at = now
        db.add(
            OrderEvent(
                order_id=order.id,
                type="rider_assigned",
                detail=f"rider {rider.id} accepted",
            )
        )
        db.commit()
        db.refresh(order)
        publish_order_event(db, order, "rider_assigned")
        return order


def reject_offer(rider: User, offer_id: str) -> Offer:
    with write_lock, SessionLocal() as db:
        offer = db.get(Offer, offer_id)
        if offer is None or offer.rider_id != rider.id:
            raise ApiError(404, "NOT_FOUND", "Offer not found for this rider")
        if offer.status != "PENDING":
            raise ApiError(
                409, "OFFER_NOT_PENDING", f"Offer is already {offer.status}"
            )
        offer.status = "REJECTED"
        offer.responded_at = utcnow()
        db.commit()
        enqueue_dispatch(offer.order_id)
        return offer
