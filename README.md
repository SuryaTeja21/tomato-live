# Tomato Live

Backend service for real-time food order dispatch, rider telemetry, signed payment webhooks, one-time delivery handoff PIN verification, route batching, surge-aware assignment, SSE live tracking with ETA, operational delay classification, and tool-grounded AI customer support.

- **Live Deployment**: [https://tomato-live-omfd.onrender.com](https://tomato-live-omfd.onrender.com) (`GET /` redirects to `/docs`)
- **OpenAPI / Swagger UI**: [https://tomato-live-omfd.onrender.com/docs](https://tomato-live-omfd.onrender.com/docs)
- **Health Check**: [https://tomato-live-omfd.onrender.com/health](https://tomato-live-omfd.onrender.com/health)
- **Architecture & Trade-offs**: See [ARCHITECTURE.md](ARCHITECTURE.md)

---

## Tech Stack
- **Language / Runtime**: Java 21, Spring Boot 3.5.7
- **Persistence & Migrations**: PostgreSQL 16, `JdbcTemplate`, Flyway (`V1`–`V5`)
- **Location Store & Async Queue**: Redis 7 (`GEOADD`/`GEOSEARCH`, last-seen `ZSET`, Redis Streams `dispatch:orders`)
- **Auth & Docs**: Stateless HS256 JWT (`spring-boot-starter-oauth2-resource-server`), SpringDoc OpenAPI (`/docs`)
- **AI Support**: Google Gemini REST API (`LLM_MODEL`, default `gemini-3.5-flash-lite`) or OpenAI-compatible tool calling with deterministic template fallback

---

## Local Setup

### Prerequisites
- Java 21 (Temurin/OpenJDK 21)
- Maven 3.9+
- Docker & Docker Compose
- Node.js 20+ (optional, to run the 200-order / 100-rider simulator)

### 1. Start PostgreSQL and Redis
```bash
docker compose up -d
```

### 2. Configure Environment Variables
Copy `.env.example` to `.env` (never commit `.env`; it is gitignored) or export variables directly:
```bash
cp .env.example .env
# Edit .env and set a 32+ character JWT_SECRET, WEBHOOK_SECRET=whsec_aiopen_r2_test, etc.
```

Required / supported environment variables:

| Variable | Default / Required | Description |
|---|---|---|
| `DB_URL` | `jdbc:postgresql://localhost:5432/tomato` | PostgreSQL JDBC URL (for Neon direct connections use `?sslmode=require&channelBinding=require`) |
| `DB_USER` | `tomato` | PostgreSQL username |
| `DB_PASSWORD` | `tomato` | PostgreSQL password |
| `REDIS_URL` | `redis://localhost:6379` | Redis connection URL |
| `JWT_SECRET` | **Required** (32+ chars) | Secret key for HS256 JWT signing & verification |
| `EVAL_ENABLED` | `false` | Set `true` to enable `POST /api/eval/actors` |
| `WEBHOOK_SECRET` | empty | HMAC-SHA256 webhook secret (`whsec_aiopen_r2_test` for eval tests) |
| `ADMIN_EMAIL` | empty | Optional startup admin email seeded if absent |
| `ADMIN_PASSWORD` | empty | Optional startup admin password (<= 72 chars) |
| `LLM_API_KEY` | empty | Gemini (or OpenAI `sk-...`) API key; falls back to `GEMINI_API_KEY`, or deterministic templates if unset |
| `LLM_MODEL` | `gemini-3.5-flash-lite` | Gemini model ID |
| `DISPATCH_BATCH_ENABLED` | `true` | Enables 2-order route batching |
| `DISPATCH_BATCH_MAX_DELIVERY_KM` | `1.0` | Max Haversine distance (km) between batched order destinations |
| `DISPATCH_SURGE_RADIUS_KM` | `3.0` | Radius (km) for local READY demand vs free-rider supply ratio |
| `DISPATCH_SURGE_THRESHOLD_RATIO` | `1.0` | Demand/supply ratio above which surge pressure rises |
| `DISPATCH_SURGE_SLOPE` | `0.5` | Linear surge pressure slope above threshold ratio |
| `DISPATCH_SURGE_MAX_MULTIPLIER` | `3.0` | Cap on surge pressure multiplier (`1.0`–`3.0`) |
| `DISPATCH_SURGE_AGE_BOOST_PER_SEC` | `0.005` | Wait-time boost per second since `ready_at` |
| `DISPATCH_SURGE_RIDER_PENALTY_KM` | `1.5` | Rider detour penalty (km per unit pressure > `1.0`) near competing hotspots |
| `DELIVERY_PIN_TTL_MS` | `900000` | One-time delivery PIN validity window (`15m` default) from `PICKED_UP` |
| `DELIVERY_PIN_MAX_ATTEMPTS` | `5` | Maximum wrong delivery PIN attempts before verification is exhausted |

### 3. Run Locally with Maven
```bash
set -a && source .env && set +a
mvn spring-boot:run
```
Open `http://localhost:8080/docs` in a browser.

### 4. Build & Run with Docker
```bash
docker build -t tomato-live .
docker run --rm -p 8080:8080 --network tomato-live_default \
  -e DB_URL=jdbc:postgresql://postgres:5432/tomato \
  -e DB_USER=tomato \
  -e DB_PASSWORD=tomato \
  -e REDIS_URL=redis://redis:6379 \
  -e JWT_SECRET="replace-with-at-least-32-random-characters" \
  -e EVAL_ENABLED=true \
  -e WEBHOOK_SECRET=whsec_aiopen_r2_test \
  tomato-live
```

---

## Test Logins & Auth

- **Customer / Restaurant / Rider self-registration & login** (works locally or against the live Render deployment):
  ```bash
  # Register a customer (or RESTAURANT / RIDER)
  curl -X POST https://tomato-live-omfd.onrender.com/api/auth/register \
    -H "Content-Type: application/json" \
    -d '{"email":"customer1@example.com","password":"password123","role":"CUSTOMER","lat":12.9716,"lng":77.5946}'

  # Sign in with the registered email & password
  curl -X POST https://tomato-live-omfd.onrender.com/api/auth/login \
    -H "Content-Type: application/json" \
    -d '{"email":"customer1@example.com","password":"password123"}'
  ```
- **Admin account**: Admins cannot self-register. Set `ADMIN_EMAIL` and `ADMIN_PASSWORD` in your deployment environment at startup and sign in via `POST /api/auth/login`.
- **Bulk eval actors** (when `EVAL_ENABLED=true`):
  ```bash
  curl -X POST https://tomato-live-omfd.onrender.com/api/eval/actors \
    -H "Content-Type: application/json" \
    -d '{"riders":2,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}'
  ```

---

## API Contract & Assumed Formats

All authenticated routes require `Authorization: Bearer <jwt>`. All errors use the shape `{"error":{"code":"...","message":"..."}}`.

### Orders & Payments
- **`POST /api/orders`** (`CUSTOMER`, requires `Idempotency-Key` header):
  ```json
  {
    "restaurant_id": "uuid",
    "total": 245.50,
    "delivery_lat": 12.9900,
    "delivery_lng": 77.6200,
    "items": [{ "name": "Masala Dosa", "quantity": 2, "price": 122.75 }]
  }
  ```
  - `total` is optional when non-empty `items` with unit prices are provided (computed server-side as $\sum \text{quantity} \times \text{price}$ using `BigDecimal`); omitted `delivery_lat`/`delivery_lng` fall back to the customer's registered coordinates (if provided, both must be present).
  - Supports aliases `restaurantId`, `deliveryLat`, `deliveryLng`, `items[].title`, `items[].qty`, and `items[].unit_price` / `unitPrice`.
  - Same `Idempotency-Key` + same normalized payload returns the existing order (`200`); different payload returns `409`.
- **`GET /api/orders/:id`** (`CUSTOMER` owner, `RESTAURANT` owner, assigned `RIDER` or rider with active `PENDING` offer, or `ADMIN`). While `status == PICKED_UP` and the handoff PIN is active, returns `delivery_pin` and `delivery_pin_expires_at` **only** to the owning `CUSTOMER` (never returned to `RIDER`, `RESTAURANT`, or `ADMIN`, and never before pickup or after `DELIVERED`/`CANCELLED`).
- **`POST /api/orders/:id/status`** (accepts case-insensitive `status` strings):
  ```json
  {
    "status": "ACCEPTED | READY | PICKED_UP | DELIVERED | CANCELLED",
    "reason": "optional",
    "delivery_pin": "required 6-digit string for DELIVERED"
  }
  ```
  (`deliveryPin` is accepted as an alias for `delivery_pin`.)
  - `ACCEPTED`: `RESTAURANT` owner only, requires `paid_at IS NOT NULL` (`PLACED → ACCEPTED`; unpaid returns `409`).
  - `READY`: `RESTAURANT` owner (`ACCEPTED → READY`); triggers post-commit publish to Redis Stream `dispatch:orders`.
  - `PICKED_UP`: assigned `RIDER` (`READY → PICKED_UP`); generates a cryptographically random 6-digit one-time delivery PIN, stores only a salted `HmacSHA256` hash + expiry + attempt counter in Postgres, holds the ephemeral plaintext strictly in memory for the owning customer while `PICKED_UP`, and never logs plaintext.
  - `DELIVERED`: assigned `RIDER` only (`PICKED_UP → DELIVERED`, no `ADMIN` bypass); requires valid non-expired, non-exhausted `delivery_pin`. Invalid 6-digit PINs increment `delivery_pin_attempts` durably (`403`), malformed/blank PINs return `400`, and expired/exhausted PINs fail (`409`) without changing status or releasing capacity. A valid PIN transitions to `DELIVERED`, wipes stored PIN hash/salt/expiry, and releases rider capacity atomically.
  - `CANCELLED`: `CUSTOMER` (`PLACED`, `ACCEPTED`), `RESTAURANT` (`PLACED`, `ACCEPTED`, `READY`), `ADMIN` (`PLACED`, `ACCEPTED`, `READY`, `PICKED_UP`); wipes active delivery PIN state, cancels active offers, and releases rider capacity atomically.

**Delivery Handoff PIN Flow (`PICKED_UP → DELIVERED`)**:
```bash
# 1. Customer reads active PIN from GET /api/orders/:id (or live SSE GET /api/orders/:id/track) while PICKED_UP
# 2. Assigned rider completes delivery with that 6-digit PIN:
curl -X POST http://localhost:8080/api/orders/<order_id>/status \
  -H "Authorization: Bearer <rider_token>" \
  -H "Content-Type: application/json" \
  -d '{"status":"DELIVERED","delivery_pin":"123456"}'
```
- **`POST /api/payments/webhook`**:
  - Header: `X-Signature: t=<unix_seconds>,v1=<hex HMAC-SHA256(WEBHOOK_SECRET, "<t>.<raw_body>")>` (5-minute tolerance, constant-time check over exact raw body bytes).
  - Body: `{"id":"evt_...","type":"payment.succeeded","data":{"order_id":"uuid","amount":245.50}}`.
  - Duplicate event IDs return `409`; amount mismatches roll back `webhook_events` and return `400`.

### Rider Locations & Dispatch
- **`POST /api/riders/:id/location`** (`RIDER` owner): `{"lat": 12.9716, "lng": 77.5946}`. Updates Redis `GEO` (`riders:geo`) + last-seen `ZSET` (`riders:last_seen`); silent > `60s` goes offline.
- **`GET /api/riders/:id/offers`** (`RIDER` owner or `ADMIN`): returns `{"offers":[{"offer_id","order_id"}]}` (broken/half-expired batches are withheld and cleaned up before surfacing).
- **`POST /api/riders/:id/offers/:offerId/accept`** (`RIDER` owner): empty body or `{}`. Atomically updates `orders`, `offers`, `dispatch_batches`, and `riders.active_orders` in strict `orders → offers → dispatch_batches → riders` lock order; rejects expired offers (`> 30s`) with `409`.
- **Route Batching** (`DISPATCH_BATCH_ENABLED=true`, `DISPATCH_BATCH_MAX_DELIVERY_KM=1.0`):
  - Pairs up to 2 eligible `READY`, unassigned orders with no active offer whose delivery locations are within `1.0 km`, offering both via one durable `dispatch_batches` row to an online rider with `>= 2` free slots (`active_orders + pending_offers + 2 <= capacity`).
  - If no eligible peer or 2-slot rider is free, falls back immediately to single-order dispatch without delaying orders. When an order later becomes `READY`, waiting eligible nearby `READY` orders are reconsidered automatically.
  - Accepting either offer in a `PENDING` batch atomically assigns both orders and reserves 2 capacity slots (returning `order_ids` and `batch_id` alongside `offer_id`/`order_id`/`rider_id`/`status`; a subsequent `/accept` call on the unconfirmed sibling from a pre-fetched `GET /offers` snapshot confirms once without double-charging capacity, while duplicate accepts return `409`). If either offer expires or either order cancels pre-accept, the entire `PENDING` batch closes atomically and any surviving `READY` order is re-dispatched immediately.
- **Surge-Aware Assignment** (dispatch priority & rider selection only; customer totals, prices, and payment webhooks are unchanged):
  - Around any point, local demand $D$ counts `READY` unassigned orders within `DISPATCH_SURGE_RADIUS_KM` (`3.0 km`) and local supply $S$ counts free online riders (`active_orders + pending_offers < capacity`) within `3.0 km`. Effective supply $\max(0.5, S)$ handles zero-supply zones without division by zero, keeping higher waiting demand $D$ ranked above single waiting orders. Pressure $P \in [1.0, 3.0]$ is $1.0$ if $D = 0$ or $D / \max(0.5, S) \le 1.0$, else $\min(3.0, 1.0 + (D / \max(0.5, S) - 1.0) \cdot 0.5)$.
  - **Order prioritization**: Stream micro-batches and recovery sweeps score orders by `P + waitSeconds * 0.005`, dispatching strictly higher pressure tiers first with deterministic `(ready_at ASC, order_id ASC)` tie-breaking.
  - **Rider scoring**: Each candidate rider's effective cost is `distKm + 1.5 * max(0.0, competingPressure - 1.0)` over competing unassigned orders outside the restaurant's `0.5 km` cluster, breaking equal scores deterministically by physical `distKm ASC`, then `rider_id ASC`.

### Rate Limiting (Per-Instance In-Memory)
- **`/api/auth/**`**: `30` requests/minute per client IP (`CF-Connecting-IP` → first entry of `X-Forwarded-For` → `remoteAddr`).
- **`/api/support/ask`**: `20` requests/minute per authenticated customer (`JWT sub`).
- Exceeding either limit returns `429 Too Many Requests` with `Retry-After` (seconds) and `{"error":{"code":"TOO_MANY_REQUESTS","message":"..."}}`. No other routes are rate-limited. Note: state is in-memory per application instance.

### Live Tracking (SSE), Ops Delays & AI Support
- **`GET /api/orders/:id/track`** (`CUSTOMER` owner only, `text/event-stream`):
  Streams initial snapshot immediately, live status/payment/assignment transitions, `delivery_pin` + `delivery_pin_expires_at` strictly while `PICKED_UP` and active (cleared on `DELIVERED`/`CANCELLED`), real-time rider location + Haversine ETA updates, and `: heartbeat` comments every `15s` without holding JDBC connections. Completes automatically on `DELIVERED` or `CANCELLED`.
- **`GET /api/ops/delays`** & **`GET /api/ops/orders/:id/delay`** (`ADMIN` only):
  Classifies order delays (`PAYMENT_PENDING`, `RESTAURANT_ACCEPTANCE_DELAY`, `KITCHEN_PREP_DELAY`, `RIDER_OFFERS_EXPIRED`, `NO_AVAILABLE_RIDER`, `RIDER_PICKUP_DELAY`, `RIDER_OFFLINE`, `TRANSIT_DELAY`, `ON_TIME`, `CANCELLED`).
- **`POST /api/support/ask`** (`CUSTOMER` only):
  ```json
  { "question": "Where is my order and why is it late?", "order_id": "optional-uuid" }
  ```
  Executes customer-scoped tools (**tool names**: `list_my_orders`, `get_order_status`, `get_order_delay_analysis`) where `customer_id` is bound from the JWT outside the model, preserves Gemini `thoughtSignature` across tool turns, verifies returned status enums against tool outputs, and falls back to deterministic templates if the LLM fails or times out.

---

## Integration Tests & Simulator

### Run Integration Tests
Requires Docker Postgres and Redis running (`docker compose up -d`):
```bash
mvn test
```
Runs 29 integration tests across [OrderAndPaymentIntegrationTest.java](src/test/java/com/tomato/OrderAndPaymentIntegrationTest.java), [DispatchIntegrationTest.java](src/test/java/com/tomato/DispatchIntegrationTest.java), [RouteBatchingAndSurgeIntegrationTest.java](src/test/java/com/tomato/RouteBatchingAndSurgeIntegrationTest.java), [DispatchIdleAndScaleToZeroTest.java](src/test/java/com/tomato/DispatchIdleAndScaleToZeroTest.java), [TrackingOpsAndSupportIntegrationTest.java](src/test/java/com/tomato/TrackingOpsAndSupportIntegrationTest.java), [RateLimitIntegrationTest.java](src/test/java/com/tomato/RateLimitIntegrationTest.java), and [DeliveryPinIntegrationTest.java](src/test/java/com/tomato/DeliveryPinIntegrationTest.java) covering parallel idempotency races, item-computed totals and field aliases, conditional state transitions, webhook tampering/replay, 60s offline detection, 30s offer expiry + late accept + recovery sweep, parallel burst dispatch (`XACK`/`XDEL` trimmed stream) without over-offering, 2-order route batching + atomic batch accept/expiry/cancel/reconsideration + surge-aware order prioritization & rider selection, idle-skipping sweeps + startup recovery + concurrent flag races, parallel accept & `cancel-during-accept` races, SSE connection-pool safety, ops delay classification, Gemini multi-turn tool calling (`thoughtSignature` + delay grounding + anti-hallucination + fallback + prompt aliases), per-route rate limiting, and secure delivery handoff PIN verification (role/lifecycle visibility, salted hash storage, wrong/expired/exhausted attempts, unauthorized riders, parallel delivery/cancel races, and exactly-once capacity release).

### Run the 200-Order / 100-Moving-Rider Simulator
```bash
BASE_URL=http://localhost:8080 node scripts/simulate.mjs
```
Configurable env flags: `ORDERS=200`, `RIDERS=100`, `RIDER_CAPACITY=2`, `CONCURRENCY=20`, `WEBHOOK_SECRET=whsec_aiopen_r2_test`. The simulator fetches each customer's one-time `delivery_pin` from `GET /api/orders/:id` after `PICKED_UP` and submits it in `DELIVERED`.

Measured locally against the packaged app (`POSTGRES 16` & `REDIS 7` via Compose, with route batching, surge dispatch, and delivery PIN verification active):
- `orders_created`: `200`, `orders_delivered`: `200` in `3.56s`
- `location_pings_sent`: `500`
- `double_assignments`: `0`, `over_capacity_violations`: `0`, `max_rider_active_observed`: `2`, `error_count`: `0`
- `create_latency_p50_ms`: `19ms`, `p95`: `119ms`
- `ready_to_delivered_p50_ms`: `585ms`, `p95`: `724ms`

### Live Deployment & Full Endpoint Check
- On Render (`https://tomato-live-omfd.onrender.com`), post-deploy verification confirmed `GET /health` (`200`), `GET /docs` (`302 → /swagger-ui/index.html`), and `GET /v3/api-docs` (`200` including `delivery_pin`).
- All 17 local end-to-end API checks across all 16 OpenAPI paths (`/`, `/health`, `/docs`, `/v3/api-docs`, auth register/login + admin login, eval actors, idempotent order creation, raw-body HMAC webhooks, rider location pings, batched offer listing/accept, order detail & SSE tracking with `delivery_pin`, status transitions + PIN checks, customer support ask, admin ops delay classification, and `/api/auth/**` `429` rate limiting) passed against Docker Compose PostgreSQL 16 & Redis 7 (`fallback=true` on local `/api/support/ask` when `LLM_API_KEY` is unset).

Measured live against Render (`0.1` vCPU free tier) + Neon PostgreSQL (`ap-southeast-1`) prior to adding the route-batching, surge-aware dispatch, and delivery PIN features (`ORDERS=300 RIDERS=100 CONCURRENCY=15 RIDER_CONCURRENCY=15 PING_INTERVAL_MS=5000 POLL_INTERVAL_MS=1200 TIMEOUT_MS=120000`):
- `orders_created`: `300`, `orders_delivered`: `300`, `unassigned_orders`: `0`, `error_count`: `0` (`elapsed_sec`: `256.78s` including cross-WAN sequential order creation)
- `double_assignments`: `0`, `over_capacity_violations`: `0` (`max_rider_active_observed`: `2`)
- `ready_to_delivered_p50_ms`: `76795ms` (`76.8s`), `p95`: `82803ms` (`82.8s`), `location_pings_sent`: `1400`

---

## Honest Feature Status

- [x] **M1** Auth & roles (`CUSTOMER`, `RESTAURANT`, `RIDER`, `ADMIN` JWT), Jakarta validation, consistent `ApiError` format, `/docs` OpenAPI
- [x] **M2** Order state machine (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` + `CANCELLED`) with conditional `UPDATE`s and parallel-safe `Idempotency-Key`
- [x] **M3** Rider locations via pipelined Redis `GEOADD` + `ZADD` last-seen sorted set (`60s` offline cutoff + periodic pruning)
- [x] **M4** Async Redis Stream dispatch worker (`AFTER_COMMIT`), `30s` offer expiry & re-offer to next rider, recovery sweep, atomic conditional accept (`orders → offers → riders`)
- [x] **M5** Customer-only SSE live tracking (`GET /api/orders/:id/track`) with moving rider location, dynamic Haversine ETA, heartbeats, and zero held DB connections
- [x] **M6** Signed payment webhook (`X-Signature` raw-body HMAC-SHA256, constant-time compare, 5-minute window, exact amount check, atomic deduplication)
- [x] **M7** AI support (`POST /api/support/ask`) with `gemini-3.5-flash-lite` tool calls scoped to JWT customer, status grounding, template fallback, and admin delay classification (`/api/ops/delays`)
- [x] **Handoff PIN** One-time 6-digit customer delivery PIN verification on `PICKED_UP → DELIVERED` (`V5` salted `HmacSHA256` hash + expiry + bounded attempts, customer-only order/SSE visibility, atomic `DELIVERED` transition and capacity release)
- [x] **G1** Integration tests for idempotency, webhook, dispatch, cancel-during-accept, SSE, delivery handoff PIN, route batching/surge, rate limiting, and LLM tool-calling races
- [x] **G2** Standalone 200-order / 100-moving-rider simulator ([scripts/simulate.mjs](scripts/simulate.mjs))
- [x] **Bonus** Route batching (up to 2 nearby `READY` orders per route) — durable `dispatch_batches` (`V4`), configurable delivery radius (`1.0 km` default), atomic batch accept/expiry/cancellation & recovery reconciliation
- [x] **Bonus** Surge-aware assignment — local `READY` demand vs free-rider supply pressure scoring for stream/recovery prioritization and rider selection with deterministic boundary/tie behavior and zero customer pricing changes
- [x] **Bonus** Per-route rate limiting — per-instance in-memory sliding window on `/api/auth/**` (30/min per IP) and `/api/support/ask` (20/min per user)

---

## AI Usage Log
- **Starter skeleton**: Initial Spring Boot project, Flyway `V1` schema, `SecurityConfig`, `AuthController`, `ErrorHandler`, and `EvalController` provided in starter template.
- **Coding Assistant (Antigravity / Gemini)**: Implemented Steps 2–5 incrementally, both dispatch bonus features, and secure delivery handoff PIN verification (order idempotency & state machine, raw-body HMAC payment webhook, Redis GEO + Stream dispatch worker + idle-skipping recovery/expiry sweeps + Hikari scale-to-zero settings + durable 2-order route batching & surge-aware dispatch prioritization/rider scoring, salted HMAC-SHA256 6-digit handoff PIN verification + atomic capacity release, SSE tracking + Haversine ETA, ops delay classifier, Gemini `gemini-3.5-flash-lite` tool loop with `thoughtSignature` preservation & grounding/fallback, per-route rate limiting, integration tests, simulator, and documentation), debugged multi-context Spring test stream sharing, Neon JDBC configuration, delayed-explanation grounding (`fallback: false`), multi-worker `READ COMMITTED` offer insertion (`6`-worker pool + striped per-rider locks + `RiderCapacityFreedEvent`), single-offer cancel lock ordering (`FOR UPDATE`), and committed wrong-PIN attempt increments via `TransactionTemplate`, and verified all `29/29` integration tests, `17/17` local end-to-end API checks, the `200`-order local simulator run, and post-deploy Render `/health` + `/docs` + `/v3/api-docs` checks.
