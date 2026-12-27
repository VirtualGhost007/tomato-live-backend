# Tomato Live — Architecture

Order dispatch and live tracking backend for a food-delivery platform doing
~50,000 orders/day in one city. One deployable (FastAPI + SQLAlchemy), clear
module boundaries, so each piece can be split out when scale demands it.

## System diagram

```mermaid
flowchart LR
    subgraph Clients
        C[Customer app]
        R[Restaurant app]
        D[Rider app]
        P[Payment provider]
    end

    subgraph API["FastAPI service (one deployable)"]
        AUTH[Auth / JWT roles]
        ORD[Order API + state machine]
        LOC[Location ingestion]
        WH[Payment webhook]
        SUP[AI support - tool calls]
        SSE[SSE tracking gateway]
        Q[(Async dispatch queue)]
        W[Dispatch worker + 1s sweeper]
        BUS[In-process event bus]
    end

    DB[(SQLite / PostgreSQL)]
    REDIS[(Redis GEO - optional)]

    C -->|POST /api/orders Idempotency-Key| ORD
    R -->|POST /api/orders/:id/status READY| ORD
    ORD -->|enqueue, never inline| Q
    Q --> W
    W -->|nearest rider, 30s offer| D
    D -->|accept offer| ORD
    D -->|POST location every 5s| LOC
    LOC --> DB
    LOC -.->|GEOADD| REDIS
    W -.->|GEOSEARCH| REDIS
    P -->|signed webhook| WH
    WH --> DB
    ORD --> BUS
    LOC --> BUS
    BUS --> SSE
    SSE -->|status + rider location + ETA| C
    SUP -->|get_order_status / get_eta / classify_delay| DB
    AUTH --- ORD
    ORD --> DB
    W --> DB
```

## Request flows

**Order lifecycle** — `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`,
cancellation allowed before pickup. Illegal transitions return
`409 ILLEGAL_TRANSITION`; repeating the current status is a safe no-op so
client retries never break. `ACCEPTED` is gated on `payment_status = PAID`.
Order creation is idempotent on `(customer_id, Idempotency-Key)`: a replay
returns the original order with `200` and `Idempotent-Replay: true`.

**Dispatch (never inside the HTTP request)** — marking an order `READY` only
enqueues work. A single async worker consumes the queue; a 1-second sweeper
expires offers (30s TTL), marks riders silent for 60s offline, and retries
unassigned READY orders. The nearest available rider (haversine, with
load/batching/surge adjustments) gets an offer; on expiry or rejection the
order moves to the next rider, skipping the slow one for a cooldown.

**Live tracking** — `GET /api/orders/:id/track` is an SSE stream. It sends an
immediate snapshot, then `status_changed`, `rider_assigned`,
`rider_location` and `payment_updated` events, each with a recomputed ETA
(rider → restaurant → customer before pickup, rider → customer after).
Events are only built when a customer is actually subscribed.

**Payments** — the mock provider posts a signed webhook
(`X-Signature: t=...,v1=HMAC-SHA256(secret, "<t>.<raw body>")`). Signature is
verified in constant time over the raw bytes, stale timestamps are rejected,
the amount is checked against the order total, and the event id is the
primary key in `payment_events`, so a replayed webhook is acknowledged but
never applied twice.

**AI support** — `POST /api/support/ask` answers "where is my order?" /
"why is it late?" through deterministic tool functions over live data
(`get_order_status`, `get_rider_location`, `get_eta`, `classify_delay`).
The response includes the tool calls made; an unknown order returns 404
instead of an invented status.

## Data model

| Table | Purpose | Key constraints |
|---|---|---|
| `users` | customer / restaurant / rider / admin, JWT role, rider capacity, online flag, latest coordinates | unique email |
| `orders` | status, payment_status, total, items, delivery point, assigned rider, idempotency key | unique `(customer_id, idempotency_key)` |
| `offers` | one rider offer per dispatch attempt: PENDING / ACCEPTED / EXPIRED / REJECTED, expiry time | **partial unique index: at most one PENDING offer per order** |
| `rider_locations` | latest position per rider (one row, upserted) | PK = rider_id |
| `payment_events` | processed webhook events | PK = provider event id (idempotency) |
| `order_events` | audit trail of status changes | indexed by order |

## Concurrency guarantees (dispatch under load)

No order to two riders, no rider over capacity — enforced in layers:

1. **Single dispatch worker + process write lock** around critical mutations.
2. **Partial unique DB index** — the database itself refuses a second
   PENDING offer for the same order.
3. **Conditional update on accept** —
   `UPDATE orders SET rider_id = ? WHERE id = ? AND rider_id IS NULL`;
   if it touches 0 rows, the accept is rejected. This holds even with
   multiple API instances.
4. **Capacity reserved at offer time** — assigned orders *and* outstanding
   PENDING offers both count against rider capacity, so parallel dispatch
   cannot over-offer a rider.

A late accept (after the 30s offer TTL) returns `409 OFFER_EXPIRED` and the
order is already re-queued to the next rider; it can never steal an order
that has moved on.

Verified: integration tests race concurrent accepts and concurrent dispatch
sweeps (exactly one winner), and the simulator delivers 300/300 orders with
100 riders, zero double assignments, capacity respected — locally in ~18s
and on the deployed URL in 88s (evaluator window: 2 minutes).

## Location writes at scale

A ping is one upsert of the rider's latest position (plus `GEOADD` when
Redis is configured) — no append-only history in the relational store, so
write volume is O(riders), not O(pings). Dispatch reads are geo-indexed
(Redis `GEOSEARCH`, or an indexed bounding-box query + haversine sort as
fallback). Routine pings do not trigger dispatch; the sweeper retries
waiting orders every second and exits early when no rider capacity is free.

## Trade-offs

| Decision | Why | Cost / when to revisit |
|---|---|---|
| One deployable, in-process queue + event bus | Brief allows it; simplest correct thing for one city; seams (`dispatch.enqueue_dispatch`, `events.bus`) are clean | Single instance only. Scale-out: Redis queue + pub/sub, then N API instances — DB-level guarantees already make that safe |
| SQLite by default, PostgreSQL via `DATABASE_URL` | Zero-setup local/demo runs; WAL mode handles the simulator load | SQLite serializes writers; production should use PostgreSQL (docker-compose included) |
| Latest-position upsert, no location history | Bounded writes, trivial reads | No route replay/analytics; add a time-series sink (Kafka → ClickHouse) if needed |
| SSE instead of WebSocket | One-way server→customer stream is all tracking needs; works through proxies, auto-reconnects | No client→server channel on the same connection (not needed here) |
| Deterministic tool-calling support, no LLM in the loop | Answers are grounded in real order data and can never invent a status; zero latency/cost | Less conversational; an LLM can later phrase the same tool results |
| Capacity reserved at offer time | Prevents over-offer races | A rider who ignores offers briefly blocks capacity (bounded by 30s TTL) |
| Generous rate limits | Abuse protection without throttling the evaluator simulator | Tune per-endpoint limits with real traffic data |

## Modules

```
app/
  main.py          app factory, middleware, health
  config.py        env-driven settings
  db.py            engine, sessions, write lock
  models.py        SQLAlchemy models + constraints
  security.py      JWT, PBKDF2 password hashing
  errors.py        one consistent error format
  geo.py           haversine, Redis GEO / DB fallback
  events.py        SSE event bus
  order_service.py state machine, ETA, idempotent creation
  dispatch.py      queue worker, sweeper, offer logic, surge
  support.py       grounded support tools + delay classification
  ratelimit.py     sliding-window ASGI middleware
  routers/         auth, orders, riders, payments, support, eval, ops
tests/             13 integration tests incl. dispatch races
scripts/simulate.py  300-order / 100-rider load simulator
```
