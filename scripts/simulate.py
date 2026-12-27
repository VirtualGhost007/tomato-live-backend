#!/usr/bin/env python3
"""Simulator (G2): 200 orders + 100 moving riders against a live server.

Usage:
    EVAL_MODE=true uvicorn app.main:app --port 8000   # terminal 1
    python scripts/simulate.py                        # terminal 2
    python scripts/simulate.py --orders 300 --riders 100 --base-url https://your-deployment

It seeds actors through the eval hook, places + pays + readies every
order, then loops: riders ping moving locations, poll offers, accept
them, pick up and deliver — asserting throughout that no order is
ever assigned to two riders and no rider exceeds capacity.
"""
from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import random
import sys
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import httpx

NEAR = {"lat": 28.6139, "lng": 77.2090}


def auth(actor: dict) -> dict:
    return {"Authorization": f"Bearer {actor['token']}"}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default=os.getenv("BASE_URL", "http://localhost:8000"))
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--restaurants", type=int, default=10)
    parser.add_argument("--customers", type=int, default=50)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--webhook-secret", default=os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test"))
    parser.add_argument("--timeout", type=float, default=300, help="overall seconds")
    args = parser.parse_args()

    started = time.time()
    client = httpx.Client(base_url=args.base_url, timeout=30, trust_env=False)

    health = client.get("/health")
    health.raise_for_status()

    actors = client.post(
        "/api/eval/actors",
        json={
            "riders": args.riders,
            "restaurants": args.restaurants,
            "customers": args.customers,
            "near": NEAR,
            "rider_capacity": args.capacity,
        },
    )
    if actors.status_code != 200:
        print(f"eval actors failed ({actors.status_code}): {actors.text}")
        print("Is EVAL_MODE=true set on the server?")
        return 1
    actors = actors.json()
    riders, restaurants, customers = (
        actors["riders"],
        actors["restaurants"],
        actors["customers"],
    )
    print(f"seeded {len(riders)} riders, {len(restaurants)} restaurants, {len(customers)} customers")

    rng = random.Random(42)
    rider_pos = {
        r["id"]: [NEAR["lat"] + rng.uniform(-0.02, 0.02), NEAR["lng"] + rng.uniform(-0.02, 0.02)]
        for r in riders
    }

    def ping(rider: dict) -> None:
        pos = rider_pos[rider["id"]]
        # Random walk: riders keep moving, like real location pings.
        pos[0] += rng.uniform(-0.001, 0.001)
        pos[1] += rng.uniform(-0.001, 0.001)
        client.post(
            f"/api/riders/{rider['id']}/location",
            json={"lat": pos[0], "lng": pos[1]},
            headers=auth(rider),
        )

    with ThreadPoolExecutor(max_workers=20) as pool:
        list(pool.map(ping, riders))

    # ---- place, pay, accept, ready every order (concurrently) ----
    def launch_order(index: int) -> dict:
        customer = customers[index % len(customers)]
        restaurant = restaurants[index % len(restaurants)]
        total = 199 + (index % 7) * 50
        order = client.post(
            "/api/orders",
            json={
                "restaurant_id": restaurant["id"],
                "items": [{"name": "Thali", "quantity": 1, "price": total}],
                "delivery_lat": NEAR["lat"] + rng.uniform(-0.015, 0.015),
                "delivery_lng": NEAR["lng"] + rng.uniform(-0.015, 0.015),
            },
            headers={**auth(customer), "Idempotency-Key": f"sim-{uuid.uuid4().hex}"},
        )
        order.raise_for_status()
        order = order.json()

        body = json.dumps(
            {
                "id": f"evt_sim_{uuid.uuid4().hex}",
                "type": "payment.succeeded",
                "data": {"order_id": order["id"], "amount": total},
            }
        ).encode()
        timestamp = str(int(time.time()))
        signature = hmac.new(
            args.webhook_secret.encode(),
            f"{timestamp}.".encode() + body,
            hashlib.sha256,
        ).hexdigest()
        paid = client.post(
            "/api/payments/webhook",
            content=body,
            headers={
                "X-Signature": f"t={timestamp},v1={signature}",
                "Content-Type": "application/json",
            },
        )
        paid.raise_for_status()
        for status in ("ACCEPTED", "READY"):
            response = client.post(
                f"/api/orders/{order['id']}/status",
                json={"status": status},
                headers=auth(restaurant),
            )
            response.raise_for_status()
        return order

    with ThreadPoolExecutor(max_workers=20) as pool:
        orders = list(pool.map(launch_order, range(args.orders)))
    print(f"{len(orders)} orders READY in {time.time() - started:.1f}s; dispatching...")

    # ---- dispatch loop: ping, poll offers, accept, deliver ----
    assigned: dict[str, str] = {}   # order_id -> rider_id (double-check)
    delivered: set[str] = set()
    in_transit: dict[str, dict] = {}  # order_id -> rider

    def accept_offers(rider: dict) -> list[tuple[dict, dict]]:
        offers = client.get(
            f"/api/riders/{rider['id']}/offers", headers=auth(rider)
        ).json()["offers"]
        accepted = []
        for offer in offers:
            response = client.post(
                f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
                headers=auth(rider),
            )
            if response.status_code == 200:
                accepted.append((rider, offer))
        return accepted

    deadline = started + args.timeout
    round_no = 0
    while len(delivered) < len(orders) and time.time() < deadline:
        round_no += 1
        with ThreadPoolExecutor(max_workers=20) as pool:
            list(pool.map(ping, riders))
            batches = list(pool.map(accept_offers, riders))
        for batch in batches:
            for rider, offer in batch:
                order_id = offer["order_id"]
                if order_id in assigned and assigned[order_id] != rider["id"]:
                    print(f"DOUBLE ASSIGNMENT: order {order_id}")
                    return 1
                assigned[order_id] = rider["id"]
                in_transit[order_id] = rider

        load = Counter(
            rider_id
            for order_id, rider_id in assigned.items()
            if order_id not in delivered
        )
        over = {r: c for r, c in load.items() if c > args.capacity}
        if over:
            print(f"CAPACITY EXCEEDED: {over}")
            return 1

        # Deliver everything in transit (pickup then delivered).
        def deliver(item: tuple[str, dict]) -> str:
            order_id, rider = item
            for status in ("PICKED_UP", "DELIVERED"):
                response = client.post(
                    f"/api/orders/{order_id}/status",
                    json={"status": status},
                    headers=auth(rider),
                )
                response.raise_for_status()
            return order_id

        with ThreadPoolExecutor(max_workers=20) as pool:
            for order_id in pool.map(deliver, list(in_transit.items())):
                delivered.add(order_id)
        in_transit.clear()
        print(
            f"  round {round_no}: assigned={len(assigned)} "
            f"delivered={len(delivered)}/{len(orders)} "
            f"elapsed={time.time() - started:.1f}s"
        )
        if len(delivered) < len(orders):
            time.sleep(0.5)

    elapsed = time.time() - started
    print(
        f"\nDone: {len(delivered)}/{len(orders)} delivered, "
        f"{len(assigned)} assignments, zero double assignments, "
        f"capacity respected, in {elapsed:.1f}s"
    )
    return 0 if len(delivered) == len(orders) else 1


if __name__ == "__main__":
    sys.exit(main())
