# Tomato Live

Backend service for real-time food order dispatch, rider telemetry, signed payment webhooks, SSE live tracking with ETA, operational delay classification, and tool-grounded AI customer support.

- **Live Deployment**: [https://tomato-live-omfd.onrender.com](https://tomato-live-omfd.onrender.com) (`GET /` redirects to `/docs`)
- **OpenAPI / Swagger UI**: [https://tomato-live-omfd.onrender.com/docs](https://tomato-live-omfd.onrender.com/docs)
- **Health Check**: [https://tomato-live-omfd.onrender.com/health](https://tomato-live-omfd.onrender.com/health)
- **Architecture & Trade-offs**: See [ARCHITECTURE.md](ARCHITECTURE.md)

---

## Tech Stack
- **Language / Runtime**: Java 21, Spring Boot 3.5.7
- **Persistence & Migrations**: PostgreSQL 16, `JdbcTemplate`, Flyway (`V1`–`V3` active schema; `V4`–`V5` retained on disk solely for live Flyway checksum compatibility and unused at runtime)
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
  (`total` is optional when non-empty `items` with unit prices are provided and is computed server-side as $\sum \text{quantity} \times \text{price}$; `delivery_lat` and `delivery_lng` are optional together and fall back to the customer's `users` row; aliases `restaurantId`, `deliveryLat`, `deliveryLng`, `items[].title`, `items[].qty`, and `items[].unit_price`/`unitPrice` are accepted.)
  Same `Idempotency-Key` + same normalized payload returns the existing order (`200`); different payload returns `409`.
- **`GET /api/orders/:id`** (`CUSTOMER` owner, `RESTAURANT` owner, assigned `RIDER` or rider with active `PENDING` offer, or `ADMIN`).
- **`POST /api/orders/:id/status`** (case-insensitive `status` strings):
  ```json
  { "status": "ACCEPTED | READY | PICKED_UP | DELIVERED | CANCELLED", "reason": "optional" }
  ```
  - `ACCEPTED`: `RESTAURANT` owner only, requires `paid_at IS NOT NULL` (`PLACED → ACCEPTED`; unpaid returns `409`).
  - `READY`: `RESTAURANT` owner (`ACCEPTED → READY`); triggers post-commit publish to Redis Stream `dispatch:orders`.
  - `PICKED_UP` / `DELIVERED`: assigned `RIDER` (`READY → PICKED_UP → DELIVERED`); `DELIVERED` releases rider capacity.
  - `CANCELLED`: `CUSTOMER` (`PLACED`, `ACCEPTED`), `RESTAURANT` (`PLACED`, `ACCEPTED`, `READY`), `ADMIN` (`PLACED`, `ACCEPTED`, `READY`, `PICKED_UP`); cancels active offers and releases rider capacity atomically.
- **`POST /api/payments/webhook`**:
  - Header: `X-Signature: t=<unix_seconds>,v1=<hex HMAC-SHA256(WEBHOOK_SECRET, "<t>.<raw_body>")>` (5-minute tolerance, constant-time check over exact raw body bytes).
  - Body: `{"id":"evt_...","type":"payment.succeeded","data":{"order_id":"uuid","amount":245.50}}`.
  - Duplicate event IDs return `409`; amount mismatches roll back `webhook_events` and return `400`.

### Rider Locations & Dispatch
- **`POST /api/riders/:id/location`** (`RIDER` owner): `{"lat": 12.9716, "lng": 77.5946}`. Updates Redis `GEO` (`riders:geo`) + last-seen `ZSET` (`riders:last_seen`); silent > `60s` goes offline.
- **`GET /api/riders/:id/offers`** (`RIDER` owner or `ADMIN`): returns `{"offers":[{"offer_id","order_id"}]}`.
- **`POST /api/riders/:id/offers/:offerId/accept`** (`RIDER` owner): empty body or `{}`. Atomically updates `orders`, `offers`, and `riders.active_orders` in strict `orders → offers → riders` lock order; rejects expired offers (`> 30s`) with `409`.

### Rate Limiting (Per-Instance In-Memory)
- **`/api/auth/**`**: `30` requests/minute per client IP (`CF-Connecting-IP` → first entry of `X-Forwarded-For` → `remoteAddr`).
- **`/api/support/ask`**: `20` requests/minute per authenticated customer (`JWT sub`).
- Exceeding either limit returns `429 Too Many Requests` with `Retry-After` (seconds) and `{"error":{"code":"TOO_MANY_REQUESTS","message":"..."}}`. No other routes are rate-limited. Note: state is in-memory per application instance.

### Live Tracking (SSE), Ops Delays & AI Support
- **`GET /api/orders/:id/track`** (`CUSTOMER` owner only, `text/event-stream`):
  Streams initial snapshot immediately, live status/payment/assignment transitions, real-time rider location + Haversine ETA updates, and `: heartbeat` comments every `15s` without holding JDBC connections. Completes automatically on `DELIVERED` or `CANCELLED`.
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
Runs 18 integration tests across [OrderAndPaymentIntegrationTest.java](src/test/java/com/tomato/OrderAndPaymentIntegrationTest.java), [DispatchIntegrationTest.java](src/test/java/com/tomato/DispatchIntegrationTest.java), [DispatchIdleAndScaleToZeroTest.java](src/test/java/com/tomato/DispatchIdleAndScaleToZeroTest.java), [TrackingOpsAndSupportIntegrationTest.java](src/test/java/com/tomato/TrackingOpsAndSupportIntegrationTest.java), and [RateLimitIntegrationTest.java](src/test/java/com/tomato/RateLimitIntegrationTest.java) covering parallel idempotency races, item-computed totals and field aliases, conditional state transitions, webhook tampering/replay, 60s offline detection, 30s offer expiry + late accept + recovery sweep, parallel burst dispatch (`XACK`/`XDEL` trimmed stream) without over-offering, idle-skipping sweeps + startup recovery + concurrent flag races, parallel accept & `cancel-during-accept` races, SSE connection-pool safety, ops delay classification, Gemini multi-turn tool calling (`thoughtSignature` + delay grounding + anti-hallucination + fallback + prompt aliases), and per-route rate limiting.

### Run the 200-Order / 100-Moving-Rider Simulator
```bash
BASE_URL=http://localhost:8080 node scripts/simulate.mjs
```
Configurable env flags: `ORDERS=200`, `RIDERS=100`, `RIDER_CAPACITY=2`, `CONCURRENCY=20`, `WEBHOOK_SECRET=whsec_aiopen_r2_test`.

Measured locally against the packaged JAR (`POSTGRES 16` & `REDIS 7` via Compose):
- `orders_created`: `200`, `orders_ready`: `200`, `orders_delivered`: `200` in `2.0s` (`unassigned_orders`: `0`)
- `location_pings_sent`: `400`
- `double_assignments`: `0`, `over_capacity_violations`: `0` (`max_rider_active_observed`: `2`), `error_count`: `0`
- `create_latency_p50_ms`: `16ms`, `p95`: `87ms`
- `ready_to_delivered_p50_ms`: `601ms`, `p95`: `700ms`

Measured live against Render (`0.1` vCPU free tier) + Neon PostgreSQL (`ap-southeast-1`) with `ORDERS=300 RIDERS=100 CONCURRENCY=8 RIDER_CONCURRENCY=8 PING_INTERVAL_MS=5000 POLL_INTERVAL_MS=1500 TIMEOUT_MS=240000`:
- `orders_created`: `300`, `orders_ready`: `300` in `77.6s` (`84.35s` from test start including `eval/actors` and initial rider pings — within the `120s` budget)
- `delivered_at_120s`: `300` (`orders_delivered`: `300`, `unassigned_orders`: `0`, `total_elapsed_sec`: `125.84s` including post-run verification of all 300 orders)
- `double_assignments`: `0`, `over_capacity_violations`: `0` (`max_rider_active_observed`: `2`), `error_count`: `0`
- `create_latency_p50_ms`: `443ms`, `p95`: `987ms`
- `ready_to_offer_p50_ms`: `18176ms` (`18.2s`), `p95`: `28788ms` (`28.8s`) (`100` riders × capacity `2` = `200` concurrent slots serving `300` orders)
- `ready_to_delivered_p50_ms`: `21887ms` (`21.9s`), `p95`: `32111ms` (`32.1s`), `location_pings_sent`: `1152`

Load times vary on free hosting: a later run of the same code delivered 108/300 within 120s and all 300 in 223s, with 0 double assignments, over-capacity violations or errors.

---

## Honest Feature Status

- [x] **M1** Auth & roles (`CUSTOMER`, `RESTAURANT`, `RIDER`, `ADMIN` JWT), Jakarta validation, consistent `ApiError` format, `/docs` OpenAPI
- [x] **M2** Order state machine (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` + `CANCELLED`) with conditional `UPDATE`s and parallel-safe `Idempotency-Key`
- [x] **M3** Rider locations via pipelined Redis `GEOADD` + `ZADD` last-seen sorted set (`60s` offline cutoff + periodic pruning)
- [x] **M4** Async Redis Stream dispatch worker (`AFTER_COMMIT`), `30s` offer expiry & re-offer to next rider, recovery sweep, atomic conditional accept (`orders → offers → riders`)
- [x] **M5** Customer-only SSE live tracking (`GET /api/orders/:id/track`) with moving rider location, dynamic Haversine ETA, heartbeats, and zero held DB connections
- [x] **M6** Signed payment webhook (`X-Signature` raw-body HMAC-SHA256, constant-time compare, 5-minute window, exact amount check, atomic deduplication)
- [x] **M7** AI support (`POST /api/support/ask`) with `gemini-3.5-flash-lite` tool calls scoped to JWT customer, status grounding, template fallback, and admin delay classification (`/api/ops/delays`)
- [x] **G1** Integration tests for idempotency, webhook, dispatch, cancel-during-accept, SSE, and LLM tool-calling races
- [x] **G2** Standalone 200-order / 100-moving-rider simulator ([scripts/simulate.mjs](scripts/simulate.mjs))
- [ ] **Bonus** Route batching (2 orders per route) — not implemented
- [ ] **Bonus** Surge-aware assignment — not implemented
- [x] **Bonus** Per-route rate limiting — per-instance in-memory sliding window on `/api/auth/**` (30/min per IP) and `/api/support/ask` (20/min per user)

---

## AI Usage Log
- Claude (Anthropic): wrote the initial Spring Boot skeleton (Flyway V1 schema, SecurityConfig, AuthController, ErrorHandler, EvalController), and helped with planning, prompts and review.
- **Coding Assistant (Antigravity / Gemini)**: Implemented Steps 2–5 incrementally (order idempotency & state machine, raw-body HMAC payment webhook, Redis GEO + Stream dispatch worker + idle-skipping recovery/expiry sweeps + Hikari scale-to-zero settings, SSE tracking + Haversine ETA, ops delay classifier, Gemini `gemini-3.5-flash-lite` tool loop with `thoughtSignature` preservation & grounding/fallback, per-route rate limiting, integration tests, simulator, and documentation), debugged multi-context Spring test stream sharing, Neon JDBC configuration, delayed-explanation grounding (`fallback: false`), and multi-worker `READ COMMITTED` offer insertion (`6`-worker pool + striped per-rider locks + `RiderCapacityFreedEvent`), reverted temporary experimental extensions while keeping `V4`/`V5` schema-compatibility migrations intact for live Flyway checksums, and verified local tests, local 200-order simulation, live M1–M7 checks, and the live 300-order Render test.
