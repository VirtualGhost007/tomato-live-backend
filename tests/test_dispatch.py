"""Dispatch races, capacity, expiry and offline detection (G1)."""
import threading
import time
from collections import Counter
from datetime import timedelta

from conftest import NEAR, auth, make_actors, ready_order, wait_for_offers

from app.config import settings
from app.db import SessionLocal
from app.dispatch import accept_offer, dispatch_waiting_orders
from app.errors import ApiError
from app.models import Offer, Order, User, utcnow


def ping(client, rider, lat, lng):
    response = client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": lat, "lng": lng},
        headers=auth(rider),
    )
    assert response.status_code == 200, response.text


def test_nearest_rider_gets_the_offer(client):
    actors = make_actors(client, riders=2)
    customer, restaurant = actors["customers"][0], actors["restaurants"][0]
    far, near_rider = actors["riders"]
    ping(client, far, NEAR["lat"] + 0.03, NEAR["lng"])       # ~3.3 km away
    ping(client, near_rider, NEAR["lat"] + 0.001, NEAR["lng"])  # ~110 m away

    ready_order(client, customer, restaurant)
    offers = wait_for_offers(client, actors["riders"])
    assert set(offers) == {near_rider["id"]}


def test_offer_expiry_moves_to_next_rider_and_late_accept_rejected(client):
    settings.offer_ttl_seconds = 1
    actors = make_actors(client, riders=2)
    customer, restaurant = actors["customers"][0], actors["restaurants"][0]
    first, second = actors["riders"]
    ping(client, first, NEAR["lat"] + 0.001, NEAR["lng"])
    ping(client, second, NEAR["lat"] + 0.01, NEAR["lng"])

    order = ready_order(client, customer, restaurant)
    offers = wait_for_offers(client, actors["riders"])
    assert set(offers) == {first["id"]}
    stale_offer = offers[first["id"]][0]

    # Let it expire; the sweeper must re-offer to the second rider.
    deadline = time.time() + 8
    moved = {}
    while time.time() < deadline:
        moved = wait_for_offers(client, [second], timeout=0.5)
        if moved:
            break
    assert set(moved) == {second["id"]}, "offer never moved to the next rider"

    # The slow rider's late accept is rejected, not silently honoured.
    late = client.post(
        f"/api/riders/{first['id']}/offers/{stale_offer['offer_id']}/accept",
        headers=auth(first),
    )
    assert late.status_code == 409

    # The second rider can still accept and owns the order.
    offer = moved[second["id"]][0]
    accepted = client.post(
        f"/api/riders/{second['id']}/offers/{offer['offer_id']}/accept",
        headers=auth(second),
    )
    assert accepted.status_code == 200
    assert accepted.json()["rider_id"] == second["id"]
    assert accepted.json()["id"] == order["id"]


def test_parallel_dispatch_never_double_assigns_or_exceeds_capacity(client):
    riders_count, capacity, orders_count = 5, 2, 30
    actors = make_actors(
        client, riders=riders_count, customers=3, capacity=capacity
    )
    restaurant = actors["restaurants"][0]
    orders = [
        ready_order(
            client, actors["customers"][i % 3], restaurant, total=200 + i
        )
        for i in range(orders_count)
    ]

    # Wait for dispatch to settle, then inspect every rider's offers.
    time.sleep(2)
    all_offers = []
    for rider in actors["riders"]:
        offers = client.get(
            f"/api/riders/{rider['id']}/offers", headers=auth(rider)
        ).json()["offers"]
        assert len(offers) <= capacity, "rider offered more than capacity"
        all_offers += [(rider, offer) for offer in offers]

    offered_order_ids = [offer["order_id"] for _rider, offer in all_offers]
    assert len(offered_order_ids) == len(set(offered_order_ids)), (
        "an order was offered to two riders"
    )
    assert len(all_offers) == riders_count * capacity

    # Accept everything offered; assignments must stay within capacity
    # and each order must end up with exactly one rider.
    for rider, offer in all_offers:
        response = client.post(
            f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
            headers=auth(rider),
        )
        assert response.status_code == 200, response.text

    with SessionLocal() as db:
        assigned = (
            db.query(Order)
            .filter(Order.rider_id.is_not(None), Order.status == "READY")
            .all()
        )
        per_rider = Counter(o.rider_id for o in assigned)
        assert all(count <= capacity for count in per_rider.values())
        assert len(assigned) == riders_count * capacity
        # Remaining orders are still waiting, unoffered — never doubled.
        waiting = [o for o in orders if o["id"] not in {a.id for a in assigned}]
        assert len(waiting) == orders_count - riders_count * capacity


def test_concurrent_accepts_of_same_offer_exactly_one_wins(client):
    actors = make_actors(client, riders=1)
    customer, restaurant = actors["customers"][0], actors["restaurants"][0]
    rider = actors["riders"][0]
    ready_order(client, customer, restaurant)
    offers = wait_for_offers(client, [rider])
    offer_id = offers[rider["id"]][0]["offer_id"]

    with SessionLocal() as db:
        rider_row = db.get(User, rider["id"])
        db.expunge(rider_row)

    results = []

    def attempt():
        try:
            accept_offer(rider_row, offer_id)
            results.append("ok")
        except ApiError as exc:
            results.append(exc.status_code)

    threads = [threading.Thread(target=attempt) for _ in range(10)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert results.count("ok") == 1
    assert all(r == 409 for r in results if r != "ok")


def test_concurrent_dispatch_sweeps_create_one_offer_per_order(client):
    actors = make_actors(client, riders=4, capacity=2)
    customer, restaurant = actors["customers"][0], actors["restaurants"][0]
    for _ in range(6):
        ready_order(client, customer, restaurant)

    threads = [
        threading.Thread(target=dispatch_waiting_orders) for _ in range(8)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    time.sleep(0.5)

    with SessionLocal() as db:
        pending = db.query(Offer).filter(Offer.status == "PENDING").all()
        per_order = Counter(o.order_id for o in pending)
        per_rider = Counter(o.rider_id for o in pending)
        assert all(count == 1 for count in per_order.values())
        assert all(count <= 2 for count in per_rider.values())


def test_silent_rider_goes_offline_and_is_skipped(client):
    actors = make_actors(client, riders=2)
    customer, restaurant = actors["customers"][0], actors["restaurants"][0]
    silent, active = actors["riders"]
    ping(client, silent, NEAR["lat"] + 0.001, NEAR["lng"])  # nearest, but...
    ping(client, active, NEAR["lat"] + 0.01, NEAR["lng"])

    # ...the nearest rider has not pinged for over 60 seconds.
    with SessionLocal() as db:
        row = db.get(User, silent["id"])
        row.last_seen_at = utcnow() - timedelta(seconds=120)
        db.commit()

    ready_order(client, customer, restaurant)
    offers = wait_for_offers(client, actors["riders"])
    assert set(offers) == {active["id"]}

    # The sweeper marks them offline.
    deadline = time.time() + 5
    while time.time() < deadline:
        with SessionLocal() as db:
            if db.get(User, silent["id"]).is_online is False:
                break
        time.sleep(0.2)
    with SessionLocal() as db:
        assert db.get(User, silent["id"]).is_online is False
