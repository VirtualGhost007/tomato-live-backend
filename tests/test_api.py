"""Contract, auth, state machine, webhook, tracking and support tests."""
from conftest import (
    NEAR,
    auth,
    make_actors,
    pay,
    place_order,
    ready_order,
    set_status,
    sign_webhook,
    wait_for_offers,
)
import json
import time


def test_eval_actors_contract(client):
    actors = make_actors(client, riders=2, restaurants=1, customers=3, capacity=2)
    assert len(actors["riders"]) == 2
    assert len(actors["restaurants"]) == 1
    assert len(actors["customers"]) == 3
    for rider in actors["riders"]:
        assert set(rider) == {"id", "token", "capacity"}
        assert rider["capacity"] == 2
    for actor in actors["restaurants"] + actors["customers"]:
        assert set(actor) == {"id", "token"}


def test_auth_roles_and_error_format(client):
    # No token -> 401 with the consistent error shape.
    response = client.post("/api/orders", json={"restaurant_id": "x"})
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "UNAUTHORIZED"

    # Register + login round-trip for each self-serve role.
    for role in ("customer", "restaurant", "rider"):
        registered = client.post(
            "/api/auth/register",
            json={
                "email": f"{role}@example.com",
                "password": "secret123",
                "role": role,
                "name": role.title(),
                "lat": NEAR["lat"],
                "lng": NEAR["lng"],
            },
        )
        assert registered.status_code == 201, registered.text
        assert registered.json()["user"]["role"] == role
        logged_in = client.post(
            "/api/auth/login",
            json={"email": f"{role}@example.com", "password": "secret123"},
        )
        assert logged_in.status_code == 200
        me = client.get(
            "/api/auth/me",
            headers={"Authorization": f"Bearer {logged_in.json()['token']}"},
        )
        assert me.json()["role"] == role

    # A rider may not place orders; a customer may not accept them.
    actors = make_actors(client)
    rider, customer, restaurant = (
        actors["riders"][0],
        actors["customers"][0],
        actors["restaurants"][0],
    )
    forbidden = client.post(
        "/api/orders",
        json={"restaurant_id": restaurant["id"], "items": []},
        headers=auth(rider),
    )
    assert forbidden.status_code == 403
    order = place_order(client, customer, restaurant)
    assert set_status(client, customer, order["id"], "ACCEPTED").status_code == 403
    # Validation error shape.
    invalid = client.post("/api/orders", json={}, headers=auth(customer))
    assert invalid.status_code == 422
    assert invalid.json()["error"]["code"] == "VALIDATION_ERROR"


def test_idempotent_order_creation(client):
    actors = make_actors(client)
    customer, restaurant = actors["customers"][0], actors["restaurants"][0]
    first = place_order(client, customer, restaurant, key="same-key")
    headers = {**auth(customer), "Idempotency-Key": "same-key"}
    replay = client.post(
        "/api/orders",
        json={
            "restaurant_id": restaurant["id"],
            "items": [{"name": "Paneer Tikka", "quantity": 1, "price": 299}],
        },
        headers=headers,
    )
    assert replay.status_code == 200
    assert replay.json()["id"] == first["id"]
    assert replay.json()["total"] == 299
    # A different key is a different order.
    other = place_order(client, customer, restaurant, key="other-key")
    assert other["id"] != first["id"]


def test_state_machine_and_payment_gate(client):
    actors = make_actors(client)
    customer, restaurant = actors["customers"][0], actors["restaurants"][0]
    order = place_order(client, customer, restaurant)

    # Cannot accept before payment succeeds.
    unpaid = set_status(client, restaurant, order["id"], "ACCEPTED")
    assert unpaid.status_code == 409
    assert unpaid.json()["error"]["code"] == "PAYMENT_REQUIRED"
    # Cannot skip states.
    assert set_status(client, restaurant, order["id"], "READY").status_code == 409

    assert pay(client, order["id"], 299).status_code == 200
    assert set_status(client, restaurant, order["id"], "ACCEPTED").json()["status"] == "ACCEPTED"
    # Repeating the same transition is an idempotent no-op.
    assert set_status(client, restaurant, order["id"], "ACCEPTED").status_code == 200
    assert set_status(client, restaurant, order["id"], "READY").json()["status"] == "READY"
    # Backwards is illegal.
    assert set_status(client, restaurant, order["id"], "ACCEPTED").status_code == 409


def test_payment_webhook_forged_replayed_and_mismatched(client):
    actors = make_actors(client)
    customer, restaurant = actors["customers"][0], actors["restaurants"][0]
    order = place_order(client, customer, restaurant)

    body = json.dumps(
        {
            "id": "evt_forged",
            "type": "payment.succeeded",
            "data": {"order_id": order["id"], "amount": 299},
        }
    ).encode()
    forged = client.post(
        "/api/payments/webhook",
        content=body,
        headers=sign_webhook(body, secret="wrong-secret"),
    )
    assert forged.status_code == 401

    stale = client.post(
        "/api/payments/webhook",
        content=body,
        headers=sign_webhook(body, ts=int(time.time()) - 3600),
    )
    assert stale.status_code == 401

    mismatch = pay(client, order["id"], 1)
    assert mismatch.status_code == 400

    ok = pay(client, order["id"], 299, event_id="evt_once")
    assert ok.status_code == 200 and ok.json()["duplicate"] is False
    replay = pay(client, order["id"], 299, event_id="evt_once")
    assert replay.status_code == 200 and replay.json()["duplicate"] is True
    fetched = client.get(f"/api/orders/{order['id']}", headers=auth(customer)).json()
    assert fetched["payment_status"] == "PAID"


def test_full_flow_sse_and_support(client):
    actors = make_actors(client, riders=2)
    customer, restaurant = actors["customers"][0], actors["restaurants"][0]
    order = ready_order(client, customer, restaurant)

    offers = wait_for_offers(client, actors["riders"])
    assert offers, "dispatch worker never offered the order"
    rider_id, rider_offers = next(iter(offers.items()))
    rider = next(r for r in actors["riders"] if r["id"] == rider_id)
    offer = rider_offers[0]
    assert offer["order_id"] == order["id"]

    accepted = client.post(
        f"/api/riders/{rider_id}/offers/{offer['offer_id']}/accept",
        headers=auth(rider),
    )
    assert accepted.status_code == 200
    assert accepted.json()["rider_id"] == rider_id
    assert accepted.json()["eta_minutes"] is not None

    # SSE: first event is a snapshot with status, rider and ETA.
    with client.stream(
        "GET", f"/api/orders/{order['id']}/track", headers=auth(customer)
    ) as stream:
        assert stream.status_code == 200
        assert "text/event-stream" in stream.headers["content-type"]
        lines = []
        for line in stream.iter_lines():
            lines.append(line)
            if line.startswith("data:"):
                break
        snapshot = json.loads(lines[-1][len("data:"):])
        assert snapshot["status"] == "READY"
        assert snapshot["rider_id"] == rider_id
        assert snapshot["rider_location"] is not None
        assert snapshot["eta_minutes"] is not None

    # Support answers from real data and shows its tool calls.
    answer = client.post(
        "/api/support/ask",
        json={"order_id": order["id"], "question": "Where is my order? Why is it late?"},
        headers=auth(customer),
    ).json()
    assert answer["status"] == "READY"
    assert "READY" in answer["answer"]
    assert answer["grounded"] is True
    assert {call["tool"] for call in answer["tool_calls"]} >= {
        "get_order_status",
        "get_eta",
        "classify_delay",
    }

    # Pickup -> delivery by the assigned rider only.
    other_rider = next(r for r in actors["riders"] if r["id"] != rider_id)
    assert set_status(client, other_rider, order["id"], "PICKED_UP").status_code == 403
    assert set_status(client, rider, order["id"], "PICKED_UP").json()["status"] == "PICKED_UP"
    # No cancellation after pickup.
    assert set_status(client, customer, order["id"], "CANCELLED").status_code == 409
    delivered = set_status(client, rider, order["id"], "DELIVERED").json()
    assert delivered["status"] == "DELIVERED"
    assert delivered["eta_minutes"] == 0


def test_cancellation_before_pickup(client):
    actors = make_actors(client)
    customer, restaurant = actors["customers"][0], actors["restaurants"][0]
    order = place_order(client, customer, restaurant)
    cancelled = set_status(client, customer, order["id"], "CANCELLED")
    assert cancelled.json()["status"] == "CANCELLED"
    assert set_status(client, restaurant, order["id"], "ACCEPTED").status_code == 409
