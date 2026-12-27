# Tomato Live — order dispatch & live tracking backend

Tomato does 50,000 orders a day in one city. When food is ready, the nearest
free rider must be assigned within seconds: no order may go to two riders, no
rider may take more than they can carry, and customers must see the rider move
live with an ETA. This is that backend — **FastAPI**, one deployable, clear
modules, OpenAPI docs at `/docs`.

**Verified locally:** 13 integration tests pass, and the simulator drives
**300 orders / 100 moving riders to delivery in ~18s** with zero double
assignments and capacity respected (the evaluation simulator allows 2 minutes).

---

## Architecture

```
                 ┌────────────────────────────────────────────────────┐
  customer ─────▶│  Order API            POST /api/orders             │
  restaurant ───▶│                       POST /api/orders/{id}/status │
  rider ────────▶│  Rider API            POST /api/riders/{id}/location│
                 │                       GET  /api/riders/{id}/offers │
                 │                       POST .../offers/{id}/accept  │
  payment ──────▶│  Webhook              POST /api/payments/webhook   │
  provider       │  AI support           POST /api/support/ask        │
                 └──────────────┬─────────────────────────────────────┘
                                │ enqueue only — dispatch NEVER
                                │ runs inside an HTTP request
                 ┌──────────────▼─────────────────────────────────────┐
                 │  Async dispatch worker (queue consumer)            │
                 │  + 1s sweeper: expire offers (30s), mark silent    │
                 │    riders offline (60s), retry waiting orders      │
                 └──────────────┬─────────────────────────────────────┘
                 ┌──────────────▼─────────────────────────────────────┐
                 │  SQLite (WAL) by default · PostgreSQL via          │
                 │  DATABASE_URL · Redis GEO via REDIS_URL            │
                 └──────────────┬─────────────────────────────────────┘
  customer ◀─────│  Realtime gateway: GET /api/orders/{id}/track (SSE)│
                 │  snapshot + status / assignment / location events  │
                 │  with a recomputed ETA on every event              │
                 └────────────────────────────────────────────────────┘
```

Sync SQLAlchemy endpoints run in FastAPI's threadpool; the dispatch worker,
sweeper and SSE streams live on the event loop and hand DB work to the
threadpool, so a dispatch sweep can never block HTTP or tracking.

### Modules

| File | Responsibility |
|---|---|
| `app/routers/` | HTTP contract: auth, orders, riders, payments, support, eval hooks, ops |
| `app/order_service.py` | Idempotent order creation + the state machine |
| `app/dispatch.py` | Queue worker, offer lifecycle, capacity, batching, surge |
| `app/events.py` | SSE pub/sub for live tracking |
| `app/geo.py` | Haversine, ETA, optional Redis GEO store |
| `app/support.py` | Grounded AI support via tool calls |
| `app/models.py` | Users (all roles), orders, offers, locations, payment events |
| `scripts/simulate.py` | 200 orders / 100 moving riders simulator (configurable) |
| `tests/` | Contract, webhook, state-machine and dispatch-race integration tests |

---

## Required contract (exact)

| Endpoint | Notes |
|---|---|
| `POST /api/orders` | Customer JWT + `Idempotency-Key` header. Body: `{"restaurant_id", "items": [{"name","quantity","price"}], "delivery_lat", "delivery_lng", "delivery_address"}`. Response includes `id`, `status`, `total`. Replaying the same key returns the original order (200 + `Idempotent-Replay: true`), never a duplicate. |
| `POST /api/orders/{id}/status` | `{"status": "ACCEPTED" \| "READY" \| "PICKED_UP" \| "DELIVERED" \| "CANCELLED"}` with role + state-machine enforcement (below). |
| `POST /api/riders/{id}/location` | `{"lat", "lng"}` ping. Marks the rider online; pushes live position + ETA to tracked orders. |
| `GET /api/riders/{id}/offers` | `{"offers": [{"offer_id", "order_id", "distance_km", "expires_at"}]}` — pending offers only. |
| `POST /api/riders/{id}/offers/{offer_id}/accept` | Atomically assigns the order; returns the order with `rider_id`. Late/expired accepts → `409`. (`.../reject` also exists.) |
| `GET /api/orders/{id}/track` | **SSE** (`text/event-stream`). First event `snapshot`, then `status_changed` / `rider_assigned` / `rider_location` / `payment_updated` events, each `{"type","order_id","status","rider_id","rider_location":{"lat","lng"},"eta_minutes",...}`. Auth via `Authorization: Bearer …` or `?token=…` (for browser `EventSource`). |
| `POST /api/payments/webhook` | Body `{"id","type":"payment.succeeded","data":{"order_id","amount"}}`, header `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`. |
| `POST /api/support/ask` | `{"order_id", "question": "where is my order? why is it late?"}` → grounded answer + tool calls. |
| `POST /api/eval/actors` | Test hook, only when `EVAL_MODE=true` (below). |
| `GET /docs` | OpenAPI. `GET /health` → `{"status":"ok"}`. |

### Test hooks (kept exactly as specified)

```bash
curl -X POST $BASE/api/eval/actors -H 'Content-Type: application/json' -d '{
  "riders": 100, "restaurants": 10, "customers": 50,
  "near": {"lat": 28.6139, "lng": 77.2090}, "rider_capacity": 2}'
# -> {"riders":[{"id","token","capacity"}],
#     "restaurants":[{"id","token"}], "customers":[{"id","token"}]}
```

Riders are seeded **online** around `near` with a fresh location ping,
restaurants at `near`, customers nearby — so dispatch can be exercised
immediately. Enable with the env flag **`EVAL_MODE=true`** on the deployment
(without it the endpoint returns 404). Set the webhook secret on the
deployment to **`whsec_aiopen_r2_test`** (`WEBHOOK_SECRET`) so tests can sign
events; that is also the built-in default so a forgotten env var cannot break
the contract.

### Order lifecycle

```
PLACED ──(payment webhook)──▶ payment_status=PAID
PLACED ──▶ ACCEPTED ──▶ READY ──▶ PICKED_UP ──▶ DELIVERED
  └──────────┴──────────┴──▶ CANCELLED        (never after pickup)
```

- **ACCEPTED requires payment to have succeeded** (M6); before that → `409 PAYMENT_REQUIRED`.
- Only the order's restaurant can ACCEPT / mark READY; only the **assigned**
  rider can PICK_UP / DELIVER; customer/restaurant can cancel before pickup.
- Skipping or reversing states → `409 ILLEGAL_TRANSITION`. Repeating the
  current status is an idempotent no-op, so client retries are safe.
- When an order turns READY it is **enqueued**; the dispatch worker offers it
  to the nearest available rider within `DISPATCH_RADIUS_KM` (default 10 km).
  The rider has **30 seconds** to accept, otherwise the offer expires and
  moves to the next rider. Riders silent for **60 seconds** go offline and
  are skipped.

---

## Run it

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
EVAL_MODE=true WEBHOOK_SECRET=whsec_aiopen_r2_test \
  uvicorn app.main:app --host 0.0.0.0 --port 8000
# docs: http://localhost:8000/docs
```

Full stack (PostgreSQL + Redis GEO):

```bash
docker compose up --build        # API on :8000, eval mode on
```

Tests and simulator:

```bash
pip install -r requirements-dev.txt
pytest -q                        # 13 tests
python scripts/simulate.py       # 200 orders, 100 moving riders
python scripts/simulate.py --orders 300 --riders 100 --base-url https://your-deployment
```

### Deploy (submission checklist)

1. Create a **public** GitHub repo (after the brief unlocks) and push this code.
2. Deploy the included `Dockerfile` (Render: `render.yaml` is ready; Railway /
   Fly / any Docker host works the same). One worker — the dispatch queue and
   SSE pub/sub are in-process by design (scale-out path below).
3. Set env vars on the deployment:
   - `EVAL_MODE=true`
   - `WEBHOOK_SECRET=whsec_aiopen_r2_test`
   - `JWT_SECRET=<long random string>`
   - optional: `DATABASE_URL=postgresql+psycopg://…`, `REDIS_URL=redis://…`
4. Smoke-test the deployment: `GET /health`, `POST /api/eval/actors`,
   `python scripts/simulate.py --base-url <deployment> --orders 300`.

| Env var | Default | Meaning |
|---|---|---|
| `EVAL_MODE` | `false` | Enables `POST /api/eval/actors` |
| `WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | Payment webhook HMAC secret |
| `JWT_SECRET` | dev placeholder | JWT signing key |
| `DATABASE_URL` | `sqlite:///./tomato.db` | PostgreSQL URL for production |
| `REDIS_URL` | unset | Enables Redis GEO location store |
| `OFFER_TTL_SECONDS` | `30` | Offer accept window |
| `RIDER_OFFLINE_SECONDS` | `60` | Silence → offline |
| `DISPATCH_RADIUS_KM` | `10` | Nearest-rider search radius |

---

## How each requirement is met

- **M1 Auth & roles** — JWT (HS256) with `customer` / `restaurant` / `rider` /
  `admin` roles, PBKDF2 password hashing, register/login/me, Pydantic
  validation, and one error format everywhere:
  `{"detail": msg, "error": {"code", "message", "details"}}`.
- **M2 State machine + idempotency** — legal-transition table with role and
  payment gates; unique `(customer_id, idempotency_key)` constraint so a
  replayed create can never duplicate an order.
- **M3 Rider locations** — a ping upserts the rider's single latest-position
  row (plus `GEOADD` when Redis is configured), so writes are O(riders), not
  O(pings). Nearest lookup is `GEOSEARCH` with Redis, otherwise a bounding-box
  filter on indexed `(lat, lng)` + exact haversine sort. 60s silence → offline.
- **M4 Dispatch** — async queue worker (never in the HTTP request), nearest
  available rider in radius, 30s offer TTL with automatic move-to-next,
  capacity reserved at offer time (assigned + pending offers both count).
- **M5 Live tracking** — SSE snapshot + events on every status change,
  assignment and location ping; ETA recomputed from real positions
  (rider→restaurant→customer before pickup, rider→customer after).
- **M6 Payments** — HMAC-SHA256 signature over `<t>.<raw body>` with a 5-minute
  timestamp tolerance, amount checked against the order total, event id as
  primary key so replays are acknowledged as duplicates and never re-applied,
  forged signatures rejected `401`. Orders cannot be ACCEPTED before payment.
- **M7 AI support** — `POST /api/support/ask` answers "where is my order?" /
  "why is it late?" by calling tools (`get_order_status`, `get_rider_location`,
  `get_eta`, `classify_delay`) over live DB data and returning the tool calls
  with the answer — a status is never invented; unknown orders 404.
  `POST /api/support/classify-delay` exposes the ops delay classification
  (`payment_pending`, `restaurant_preparation`, `rider_assignment`,
  `rider_en_route_to_restaurant`, `rider_location_stale`,
  `rider_delivery_delay`, …) with timestamp evidence.
- **G1 Tests** — dispatch-race integration tests: parallel dispatch of 30
  orders across 5 riders, 10 concurrent accepts of one offer, 8 concurrent
  dispatch sweeps, offer expiry + late accept, offline detection, webhook
  forgery/replay, idempotency, state machine, SSE snapshot, support grounding.
- **G2 Simulator** — `scripts/simulate.py`, defaults 200 orders / 100 moving
  riders, asserts no double assignment and capacity throughout.
- **Bonus** — *Batching:* a rider already carrying an order from the same
  restaurant to a nearby drop-off (≤2 km) gets a score bonus, so two orders on
  one route land on one rider. *Surge-aware assignment:* surge factor
  (waiting orders ÷ free capacity) is computed every sweep; under surge the
  scoring leans on free capacity to spread load, and `GET /api/dispatch/surge`
  exposes the factor + pricing multiplier. *Rate limiting:* sliding-window
  per-actor limits (generous enough for the simulator) returning `429`.

## Walkthrough answers

**How do you prevent double assignment?** Four layers. (1) Dispatch runs in a
single queue-consumer worker, and every dispatch/accept/status mutation runs
under a write lock inside a DB transaction, so check-then-write never
interleaves. (2) A partial unique index allows only one `PENDING` offer per
order in the database itself. (3) Accept performs a conditional
`UPDATE … WHERE rider_id IS NULL`; if it touches 0 rows the accept is
rejected — this holds even across multiple app instances. (4) Capacity is
reserved when the offer is created (assigned + pending both count), so
parallel dispatch cannot over-offer a rider either.

**What happens when a rider accepts after the timeout?** The offer is already
`EXPIRED` (the 1s sweeper expires it at 30s and re-queues the order for the
next-nearest rider, skipping the slow rider for a cooldown). The late accept
gets `409 OFFER_EXPIRED` — it never steals an order that has moved on, and if
the order was meanwhile assigned, the conditional update rejects it anyway.

**How do location writes scale?** A ping is one upsert of the rider's latest
position (+ `GEOADD` with Redis) — no append-only history in the relational
store, so 50k orders/day with pings every 5s is ~20 writes/sec per 100 active
riders, trivially absorbed. Reads for dispatch are geo-indexed
(`GEOSEARCH` / bounding box + haversine), and tracking fan-out only builds an
event when a customer is actually subscribed. The scale-out path is: Redis
for GEO + pub/sub + queue, PostgreSQL for orders/offers, multiple API
instances behind a load balancer — the conditional-update and unique-index
guarantees already make that safe; the in-process queue/bus are the only
single-instance pieces, behind clean seams (`dispatch.enqueue_dispatch`,
`events.bus`).

## Test logins

There are no hard-coded demo passwords. Two ways to get working tokens:

1. **Eval actors (fastest)** — with `EVAL_MODE=true` on the deployment:
   `POST /api/eval/actors` with
   `{"riders": 100, "restaurants": 10, "customers": 50, "near": {"lat": 28.6139, "lng": 77.2090}, "rider_capacity": 2}`
   returns ready-to-use JWTs for every actor. Riders are seeded online
   around `near`, so dispatch works immediately.
2. **Register + login** — `POST /api/auth/register`
   (`{"email", "password", "name", "role"}` where role is
   customer/restaurant/rider), then `POST /api/auth/login` for a JWT.
   Admin self-registration is disabled unless `ALLOW_ADMIN_REGISTER=true`.

Interactive docs with an Authorize button: `/docs` on the deployment.

## Feature status

| Requirement | Status |
|---|---|
| M1 Auth + roles (JWT), validation, one error format | ✅ Done |
| M2 Order state machine + idempotent creation | ✅ Done |
| M3 Rider location pings, 60s silence → offline | ✅ Done (Redis GEO optional) |
| M4 Async dispatch, nearest rider, 30s offer, race-safe | ✅ Done |
| M5 Live SSE tracking with updating ETA | ✅ Done |
| M6 Signed payment webhook, idempotent, accept gated on payment | ✅ Done |
| M7 AI support from real data via tool calls + delay classification | ✅ Done |
| G1 Integration tests for dispatch races | ✅ 13 tests passing |
| G2 Simulator (200+ orders, 100 moving riders) | ✅ `scripts/simulate.py`; 300/300 delivered, zero double assignment |
| Bonus: batching, surge-aware assignment, rate limiting | ✅ All three |

Architecture, data model and trade-offs: see [ARCHITECTURE.md](ARCHITECTURE.md).

## AI usage log

Built with AI assistance (Muse) during the Round 2 build window, as the
brief allows. AI was used to scaffold the FastAPI service, write the
dispatch/payment/tracking modules, integration tests and simulator, and to
debug performance under the 300-order load test (connection-pool sizing,
dispatch sweep cost). Design decisions — state machine rules, offer TTL and
capacity reservation, conditional-update accept, SSE over WebSocket,
deterministic grounded support tools — were reviewed and verified against
the brief, the test suite, and a live simulator run on the deployed URL
(300/300 delivered in 88s, zero double assignments). I can explain and
defend every part of the code in the walkthrough.
