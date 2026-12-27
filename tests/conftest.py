import hashlib
import hmac
import json
import os
import tempfile
import time
import uuid

# Must be set before the app (and its settings) are imported.
os.environ["EVAL_MODE"] = "true"
os.environ["DATABASE_URL"] = "sqlite:///" + os.path.join(
    tempfile.mkdtemp(prefix="tomato-tests-"), "test.db"
)

import pytest
from fastapi.testclient import TestClient

from app.config import settings
from app.db import SessionLocal, init_db
from app.main import app
from app.models import Offer, Order, OrderEvent, PaymentEvent, RiderLocation, User

NEAR = {"lat": 28.6139, "lng": 77.2090}


@pytest.fixture()
def client():
    init_db()
    with SessionLocal() as db:
        for model in (OrderEvent, Offer, PaymentEvent, Order, RiderLocation, User):
            db.query(model).delete()
        db.commit()
    settings.offer_ttl_seconds = 30
    with TestClient(app) as test_client:
        yield test_client


def auth(actor: dict) -> dict:
    return {"Authorization": f"Bearer {actor['token']}"}


def make_actors(client, riders=3, restaurants=1, customers=1, capacity=2, near=None):
    response = client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": restaurants,
            "customers": customers,
            "near": near or NEAR,
            "rider_capacity": capacity,
        },
    )
    assert response.status_code == 200, response.text
    return response.json()


def sign_webhook(body: bytes, secret: str = "whsec_aiopen_r2_test", ts: int | None = None):
    timestamp = str(ts if ts is not None else int(time.time()))
    signature = hmac.new(
        secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256
    ).hexdigest()
    return {"X-Signature": f"t={timestamp},v1={signature}", "Content-Type": "application/json"}


def pay(client, order_id: str, amount: float, event_id: str | None = None):
    body = json.dumps(
        {
            "id": event_id or f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": amount},
        }
    ).encode()
    return client.post("/api/payments/webhook", content=body, headers=sign_webhook(body))


def place_order(client, customer, restaurant, total=299, key=None):
    headers = {**auth(customer), "Idempotency-Key": key or uuid.uuid4().hex}
    response = client.post(
        "/api/orders",
        json={
            "restaurant_id": restaurant["id"],
            "items": [{"name": "Paneer Tikka", "quantity": 1, "price": total}],
            "delivery_lat": NEAR["lat"] + 0.01,
            "delivery_lng": NEAR["lng"] + 0.01,
        },
        headers=headers,
    )
    assert response.status_code == 201, response.text
    return response.json()


def set_status(client, actor, order_id, status):
    return client.post(
        f"/api/orders/{order_id}/status", json={"status": status}, headers=auth(actor)
    )


def ready_order(client, customer, restaurant, total=299):
    """Full happy path up to READY (dispatch worker takes it from there)."""
    order = place_order(client, customer, restaurant, total=total)
    assert pay(client, order["id"], total).status_code == 200
    assert set_status(client, restaurant, order["id"], "ACCEPTED").status_code == 200
    assert set_status(client, restaurant, order["id"], "READY").status_code == 200
    return order


def wait_for_offers(client, riders, timeout=5.0):
    """Poll until at least one rider holds an offer; return {rider_id: offers}."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        found = {}
        for rider in riders:
            offers = client.get(
                f"/api/riders/{rider['id']}/offers", headers=auth(rider)
            ).json()["offers"]
            if offers:
                found[rider["id"]] = offers
        if found:
            return found
        time.sleep(0.1)
    return {}
