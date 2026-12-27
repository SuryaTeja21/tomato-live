# Tomato Live Architecture

Tomato Live is a modular Spring Boot (Java 21) backend built on `JdbcTemplate`, PostgreSQL (Flyway migrations), and Redis for high-frequency rider telemetry, asynchronous dispatch, live customer tracking, payment verification, and tool-grounded AI support.

## System Diagram

```mermaid
flowchart LR
    Clients["Customers / Restaurants / Riders / Ops"] --> API["Spring Boot REST + Security (JWT HS256)"]
    Webhook["Payment Provider Webhook"] --> API

    API --> Orders["Orders & Payments Module"]
    API --> Riders["Rider Locations & Offers Module"]
    API --> Tracking["SSE Tracking Hub (In-Memory + ETA)"]
    API --> Ops["Delay Classification Service"]
    API --> Support["AI Support Service (Scoped Tools + Fallback)"]

    Orders -->|"JdbcTemplate + Conditional UPDATEs"| PG[("PostgreSQL 16 (Source of Truth)")]
    Riders -->|"Pipelined GEOADD + ZADD"| Redis[("Redis 7 (GEO, ZSET, Stream)")]
    Orders -->|"AFTER_COMMIT OrderReadyEvent"| Redis
    Orders -->|"AFTER_COMMIT OrderUpdatedEvent"| Tracking
    Riders -->|"RiderMovedEvent (0 DB calls)"| Tracking

    Redis -->|"XREADGROUP dispatch:orders"| Worker["DispatchStreamWorker + Scheduled Sweeps"]
    Worker -->|"GEOSEARCH + ZSCORE"| Redis
    Worker -->|"Conditional Offer INSERT + Expiry"| PG
    Support -->|"HTTPS REST Tool Calls"| LLM["Gemini API (gemini-3.5-flash-lite)"]
    Support -->|"customer_id Scoped Queries"| PG
```

## Module Layout

| Package | Responsibility |
|---|---|
| `com.tomato.auth` | Stateless HS256 JWT issuance & validation, BCrypt registration/login, admin startup seeding, role-based Spring Security filter chain |
| `com.tomato.common` | Consistent `ApiError` shape, global `ErrorHandler` (JSON errors even on SSE content-negotiation requests), OpenAPI config, root redirect & `/health` |
| `com.tomato.eval` | Bulk actor creation (`POST /api/eval/actors`) gated by `EVAL_ENABLED=true` |
| `com.tomato.orders` | Idempotent order creation, role/ownership authorization, conditional `UPDATE` state machine (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` + `CANCELLED`) |
| `com.tomato.payments` | Raw-body HMAC-SHA256 webhook signature & timestamp tolerance verification, atomic `webhook_events` + `paid_at` update |
| `com.tomato.riders` | Pipelined Redis GEO + last-seen ping ingestion (`60s` offline threshold), rider offer listing, offer acceptance |
| `com.tomato.dispatch` | Redis Stream (`dispatch:orders`) single-reader + 6-worker surge-tiered pool, durable 2-order route batching (`dispatch_batches` + `SurgeCalculator`), ordered spare-capacity lookup + striped per-rider insert locks (`ON CONFLICT DO NOTHING`), `30s` offer/batch expiry & capacity-freed/missed-order recovery |
| `com.tomato.tracking` | `SseEmitter` streaming (`GET /api/orders/:id/track`) with zero long-lived DB connections, Haversine ETA calculation, periodic heartbeats |
| `com.tomato.ops` | Timestamp and offer-history delay classifier (`GET /api/ops/delays`, `GET /api/ops/orders/:id/delay`) |
| `com.tomato.support` | Customer-scoped tool functions (`list_my_orders`, `get_order_status`, `get_order_delay_analysis`), Gemini/OpenAI tool loop preserving `thoughtSignature`, grounding check, template fallback |

## Data Model

```mermaid
erDiagram
    users ||--o| riders : "role=RIDER"
    users ||--o{ orders : "customer_id"
    users ||--o{ orders : "restaurant_id"
    users ||--o{ orders : "rider_id"
    orders ||--o{ offers : "order_id"
    users ||--o{ offers : "rider_id"
    users ||--o{ dispatch_batches : "rider_id"
    dispatch_batches ||--o{ offers : "batch_id"

    users {
        uuid id PK
        text role "CUSTOMER|RESTAURANT|RIDER|ADMIN"
        text email UK
        text password_hash
        double lat
        double lng
    }
    riders {
        uuid user_id PK,FK
        int capacity "CHECK > 0"
        int active_orders "CHECK 0..capacity"
    }
    orders {
        uuid id PK
        uuid customer_id FK
        uuid restaurant_id FK
        uuid rider_id FK
        text status "PLACED|ACCEPTED|READY|PICKED_UP|DELIVERED|CANCELLED"
        numeric total "CHECK > 0"
        timestamptz paid_at
        text idempotency_key
        text request_hash
        double delivery_lat
        double delivery_lng
        text items_json
        timestamptz created_at
        timestamptz accepted_at
        timestamptz ready_at
        timestamptz picked_up_at
        timestamptz delivered_at
        timestamptz cancelled_at
        text cancel_reason
        text delivery_pin_hash
        text delivery_pin_salt
        timestamptz delivery_pin_expires_at
        int delivery_pin_attempts
    }
    dispatch_batches {
        uuid id PK
        uuid rider_id FK
        text status "PENDING|ACCEPTED|EXPIRED|CANCELLED"
        timestamptz created_at
    }
    offers {
        uuid id PK
        uuid order_id FK
        uuid rider_id FK
        uuid batch_id FK
        text status "PENDING|ACCEPTED|EXPIRED|CANCELLED"
        timestamptz expires_at
        timestamptz accept_called_at
        timestamptz created_at
    }
    webhook_events {
        text id PK
        timestamptz received_at
    }
```

### Database-Level Invariants
- **`UNIQUE (customer_id, idempotency_key)` on `orders`**: Prevents duplicate orders even under concurrent client retries.
- **`CHECK (active_orders >= 0 AND active_orders <= capacity)` on `riders`**: Makes over-capacity mathematically impossible at the database layer.
- **`CREATE UNIQUE INDEX one_active_offer_per_order ON offers(order_id) WHERE status IN ('PENDING','ACCEPTED')`**: Guarantees at most one active or accepted offer per order regardless of worker concurrency.

## Concurrency & Correctness Guarantees

1. **Parallel Idempotent Order Creation**:
   - `OrderService.createOrder` normalizes money fields (`NUMERIC(12,2)`), hashes canonical request fields (`SHA-256`), and executes `INSERT INTO orders (...) ON CONFLICT (customer_id, idempotency_key) DO NOTHING`.
   - Unlike catching `DuplicateKeyException`, `ON CONFLICT DO NOTHING` never aborts the PostgreSQL transaction. Under concurrent identical requests, PostgreSQL blocks the second transaction until the first commits, then returns `0` rows inserted; the subsequent `SELECT` matches `request_hash` (`200 OK`) or rejects mismatches (`409 CONFLICT`).

2. **Webhook Verification & Replay Prevention**:
   - `PaymentWebhookController` reads raw `byte[]` before JSON parsing so formatting/whitespace cannot alter the HMAC input.
   - `PaymentWebhookService` checks `|now - t| <= 300s` and compares `HMAC-SHA256(secret, "<t>.<rawBody>")` via `MessageDigest.isEqual` (constant-time).
   - Inside a single `@Transactional` block, it runs `INSERT INTO webhook_events (id) VALUES (?) ON CONFLICT DO NOTHING` (`409` on duplicate), checks `amount.compareTo(order.total) == 0` (`400` rollback), and sets `paid_at = now()` only where `paid_at IS NULL AND status <> 'CANCELLED'` (`409` rollback).

3. **Zero Double Assignment, Atomic Route Batching, Deadlock Prevention & Late Accepts**:
   - `AFTER_COMMIT` publishing (`@TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)`) guarantees the dispatch worker never observes an uncommitted `READY` transaction.
   - `DispatchStreamWorker` uses a single blocking `XREADGROUP` reader feeding a bounded `6`-thread worker pool (`DISPATCH_WORKER_THREADS`). When multiple stream records arrive together, they are grouped by surge-pressure tier (from `SurgeCalculator`) so higher-demand zones dispatch before lower-demand tiers while equal-pressure orders execute concurrently. Each worker first attempts 2-order route batching across nearby eligible `READY` unassigned peers (`<= 1.0 km` delivery separation) for riders with `>= 2` free slots (`createBatchOffers` inside a transaction locking `orders` in `id ASC` order `FOR UPDATE`), falling back immediately to single-order `tryInsertOfferUnderLock` (also locking `orders` `FOR UPDATE` so concurrent `cancelOrder` cannot leave a phantom `PENDING` offer) under striped per-rider locks.
   - `acceptOffer` executes conditional `UPDATE`s in one transaction, preserving the strict total lock order **`orders (order_id ASC)` → `offers (id ASC)` → `dispatch_batches` → `riders`**:
     1. Single offers lock and update 1 `orders`, 1 `offers`, and increment `active_orders` by `1`.
     2. Batched offers lock and update BOTH `orders` (`order_id ASC`), BOTH `offers` (`id ASC`, stamping `accept_called_at` on the invoked offer so any duplicate `accept` rejects with `409` while allowing one-time sibling confirmation from pre-fetched `GET /offers` loops), transition `dispatch_batches` to `ACCEPTED`, and increment `active_orders` by `2` only when `active_orders + 2 <= capacity`. If either order is unavailable or either offer is expired/cancelled, the entire transaction rolls back (`409`).
   - `cancelOrder` follows the same **`orders` → `offers (id ASC)` → `dispatch_batches` → `riders`** lock order (`UPDATE ... RETURNING rider_id`). Cancelling either order of a `PENDING` batch atomically cancels both offers and the batch, and publishes an `AFTER_COMMIT` `OrderReadyEvent` for the surviving peer so it re-dispatches immediately without waiting `30s`. `expirePendingOffers` marks whole `PENDING` batches `EXPIRED` if either offer expires or the batch becomes incomplete, re-queuing surviving `READY` orders cleanly.
   - Late accepts fail immediately in step 2 (`expires_at > now()`), even before the `1s` expiry sweep transitions the row to `EXPIRED`.

4. **Missed-Order Recovery & Idle Scale-to-Zero**:
   - On startup (`ApplicationReadyEvent`), `DispatchService` runs one recovery & expiry sweep immediately to pick up any `READY` orders or stale `PENDING` offers left over before a restart.
   - Scheduled expiry and recovery sweeps use generation-guarded pending-work flags (`offerWorkPending`/`offerGen` and `readyWorkPending`/`readyGen`). When no active `READY` unassigned orders or `PENDING` offers exist, both sweeps short-circuit before touching PostgreSQL; clearing a flag checks `gen == genBefore` so concurrent work arrival cannot race-clear the flag.
   - Combined with `hikari.minimum-idle=0`, `hikari.idle-timeout=120000`, Redis-only offline rider pruning (`pruneOfflineRiders`), and DB-free `/health`, PostgreSQL compute (Neon) can scale down to zero cleanly during idle periods.
5. **Secure Delivery Handoff PIN**:
   - On `READY → PICKED_UP`, `OrderService` generates a cryptographically random 6-digit PIN (`SecureRandom`) with a 16-byte random salt and stores only `HmacSHA256(pepper, "delivery-pin:" + salt + ":" + orderId + ":" + pin)`, expiry (`delivery_pin_expires_at`), and `delivery_pin_attempts = 0` in `orders` (`V5` migration). Plaintext is never persisted or logged and is held strictly in volatile JVM memory (`DeliveryPinService`) for the owning `CUSTOMER` while `PICKED_UP` via `GET /api/orders/:id` and SSE `GET /api/orders/:id/track`.
   - `DELIVERED` transitions run inside `TransactionTemplate` (`SELECT ... FOR UPDATE` on `orders`) so wrong-PIN attempt increments commit cleanly before returning `403`, avoiding transaction rollback of failed attempt counters, while expired or exhausted PINs fail with `409` without altering order status or rider capacity. Valid PINs atomically set `status = 'DELIVERED'`, wipe PIN hash/salt/expiry, and release rider capacity exactly once (`riders.active_orders = GREATEST(active_orders - 1, 0)`).

## Key Trade-offs & Scaling Path

| Area | Current Choice | Trade-off | How to Scale Further |
|---|---|---|---|
| **Location Store** | Redis `GEOADD riders:geo` + `ZADD riders:last_seen` in one pipeline, plus an in-memory set of verified rider IDs | Zero PostgreSQL writes per 5s ping and $O(\log N)$ radius queries; single Redis instance & single GEO key become the ceiling at extreme city/global scale | Shard `riders:geo:<region>` and `riders:last_seen:<region>` by city or geohash prefix on a Redis Cluster |
| **Dispatch Queue** | Redis Streams (`XREADGROUP` + `XACK`/`XDEL`, `MAXLEN ~ 10000`) paired with PostgreSQL recovery sweep | Much simpler ops footprint than Kafka while preserving durable at-least-once recovery via PostgreSQL | Run multiple consumer instances in `dispatch-workers` group (`XAUTOCLAIM` for crashed consumers) or partition streams by zone |
| **Route Batching** | Greedy nearest-destination pairing of up to `2` eligible `READY` orders (`<= 1.0 km` separation) persisted in `dispatch_batches`, with immediate single-order fallback | Zero artificial batching wait delay and simple 2-order atomic transactions, vs slightly lower batch rate than holding orders in a sliding time window | Add a configurable short batching dwell window in low-density suburbs or extend `dispatch_batches` from pairs to multi-stop VRP routing |
| **Surge-Aware Assignment** | Bounded local pressure multiplier (`1.0`–`3.0`) over `READY` demand vs free online supply within `3.0 km` (`0.5` denominator floor when zero local supply) + rider competing-hotspot detour penalty (`> 0.5 km` guard) | Zero pricing/payment mutations, deterministic edge & tie behavior, and prevents draining hotspots unnecessarily; per-dispatch in-memory scoring trades global optimality for low latency | Maintain pre-aggregated H3/geohash cell supply/demand counters in Redis at city scale so multi-zone pressure lookups stay $O(1)$ |
| **Live Tracking (SSE)** | In-memory `ConcurrentHashMap` registries (`byOrder`, `byRider`), holding zero Hikari DB connections during open streams | Sub-millisecond location/ETA fanout with no DB polling, assuming single app instance | Broadcast `OrderUpdatedEvent` and `RiderMovedEvent` over Redis Pub/Sub so location pings on replica A push to SSE streams on replica B |
| **AI Support** | Direct REST loop against `gemini-3.5-flash-lite` (or OpenAI) preserving `thoughtSignature`, customer-ID bound outside the LLM, with deterministic template fallback | Minimal dependency footprint, strict multi-tenant isolation, and guaranteed uptime if the LLM provider fails or times out | Add streaming token responses or richer tool coverage (menu/items, refund status) behind the same grounding check |
| **Rate Limiting** | In-memory sliding-window `HandlerInterceptor` on `/api/auth/**` (30/min per IP via `CF-Connecting-IP` / `X-Forwarded-For`) and `/api/support/ask` (20/min per user) | Zero Redis round-trips and zero dependency overhead, scoped per application instance (limits do not share across multiple replicas) | Move sliding-window counters to Redis (`INCR` + `EXPIRE` or Lua script) when scaling to multiple replicas |
