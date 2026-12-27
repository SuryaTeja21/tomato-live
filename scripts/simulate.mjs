#!/usr/bin/env node
import crypto from 'node:crypto';

const BASE_URL = (process.env.BASE_URL || 'http://localhost:8080').replace(/\/+$/, '');
const TOTAL_ORDERS = Number(process.env.ORDERS || 200);
const TOTAL_RIDERS = Number(process.env.RIDERS || 100);
const TOTAL_RESTAURANTS = Number(process.env.RESTAURANTS || 12);
const TOTAL_CUSTOMERS = Number(process.env.CUSTOMERS || 50);
const RIDER_CAPACITY = Number(process.env.RIDER_CAPACITY || 2);
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET || 'whsec_aiopen_r2_test';
const ORDER_CONCURRENCY = Number(process.env.CONCURRENCY || 20);
const RIDER_CONCURRENCY = Number(process.env.RIDER_CONCURRENCY || 25);
const PING_INTERVAL_MS = Number(process.env.PING_INTERVAL_MS || 1500);
const POLL_INTERVAL_MS = Number(process.env.POLL_INTERVAL_MS || 120);
const TIMEOUT_MS = Number(process.env.TIMEOUT_MS || 120000);

const CENTER = { lat: 12.9716, lng: 77.5946 };

function sleep(ms) {
  return new Promise(r => setTimeout(r, ms));
}

function signWebhook(ts, rawBody) {
  const sig = crypto.createHmac('sha256', WEBHOOK_SECRET).update(`${ts}.${rawBody}`).digest('hex');
  return `t=${ts},v1=${sig}`;
}

async function api(path, { method = 'GET', token, body, headers = {} } = {}) {
  const h = { ...headers };
  if (token) h['Authorization'] = `Bearer ${token}`;
  if (body !== undefined && !h['Content-Type']) h['Content-Type'] = 'application/json';
  const raw = body === undefined ? undefined : (typeof body === 'string' ? body : JSON.stringify(body));
  const res = await fetch(`${BASE_URL}${path}`, { method, headers: h, body: raw });
  const text = await res.text();
  let json = null;
  try { json = JSON.parse(text); } catch {}
  return { status: res.status, text, json };
}

function percentile(arr, p) {
  if (!arr.length) return 0;
  const sorted = [...arr].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return Math.round(sorted[idx]);
}

async function mapLimit(items, limit, fn) {
  const results = new Array(items.length);
  let next = 0;
  async function worker() {
    while (true) {
      const i = next++;
      if (i >= items.length) break;
      results[i] = await fn(items[i], i);
    }
  }
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker));
  return results;
}

async function main() {
  const tStart = Date.now();
  console.log(`Starting Tomato Live simulator: ${TOTAL_ORDERS} orders, ${TOTAL_RIDERS} moving riders -> ${BASE_URL}`);

  const actorsRes = await api('/api/eval/actors', {
    method: 'POST',
    body: {
      riders: TOTAL_RIDERS,
      restaurants: TOTAL_RESTAURANTS,
      customers: TOTAL_CUSTOMERS,
      near: CENTER,
      rider_capacity: RIDER_CAPACITY,
    },
  });
  if (actorsRes.status !== 200) {
    throw new Error(`Failed /api/eval/actors (${actorsRes.status}): ${actorsRes.text}`);
  }

  const customers = actorsRes.json.customers;
  const restaurants = actorsRes.json.restaurants;
  const riders = actorsRes.json.riders.map((r, i) => {
    const angle = (i / TOTAL_RIDERS) * Math.PI * 2;
    const dist = 0.003 + (i % 10) * 0.0012;
    return {
      ...r,
      lat: CENTER.lat + Math.sin(angle) * dist,
      lng: CENTER.lng + Math.cos(angle) * dist,
      dLat: (Math.random() - 0.5) * 0.0015,
      dLng: (Math.random() - 0.5) * 0.0015,
      activeOrders: new Set(),
      maxActiveObserved: 0,
    };
  });

  const stats = {
    ordersCreated: 0,
    ordersReady: 0,
    offersAccepted: 0,
    ordersDelivered: 0,
    locationPings: 0,
    doubleAssignments: 0,
    overCapacityViolations: 0,
    errors: [],
    createLatenciesMs: [],
    readyToDeliveredMs: [],
  };

  const orderState = new Map();
  const riderAssignedOrder = new Map();
  let stopBackground = false;

  // Initial location ping for all riders so all start online in Redis GEO + ZSET
  await mapLimit(riders, RIDER_CONCURRENCY, async r => {
    const res = await api(`/api/riders/${r.id}/location`, {
      method: 'POST', token: r.token, body: { lat: r.lat, lng: r.lng },
    });
    if (res.status === 200) stats.locationPings++;
    else stats.errors.push(`Initial ping ${r.id}: ${res.status}`);
  });

  // Background loop: continuously move all riders & ping periodically
  const moverLoop = (async () => {
    while (!stopBackground) {
      await mapLimit(riders, RIDER_CONCURRENCY, async r => {
        if (stopBackground) return;
        r.lat += r.dLat;
        r.lng += r.dLng;
        if (Math.abs(r.lat - CENTER.lat) > 0.02) r.dLat = -r.dLat;
        if (Math.abs(r.lng - CENTER.lng) > 0.02) r.dLng = -r.dLng;
        const res = await api(`/api/riders/${r.id}/location`, {
          method: 'POST', token: r.token, body: { lat: r.lat, lng: r.lng },
        });
        if (res.status === 200) stats.locationPings++;
      });
      await sleep(PING_INTERVAL_MS);
    }
  })();

  // Background loop: each rider polls offers, accepts, picks up, moves, and delivers
  const riderOfferLoop = (async () => {
    const inFlightDeliveries = [];
    while (!stopBackground && stats.ordersDelivered < TOTAL_ORDERS) {
      await mapLimit(riders, RIDER_CONCURRENCY, async r => {
        if (stopBackground) return;
        if (r.activeOrders.size >= RIDER_CAPACITY) return;
        const offersRes = await api(`/api/riders/${r.id}/offers`, { token: r.token });
        if (offersRes.status !== 200 || !offersRes.json?.offers?.length) return;

        for (const offer of offersRes.json.offers) {
          if (r.activeOrders.size >= RIDER_CAPACITY) break;
          const acc = await api(`/api/riders/${r.id}/offers/${offer.offer_id}/accept`, {
            method: 'POST', token: r.token,
          });
          if (acc.status !== 200) continue;

          stats.offersAccepted++;
          const existingRider = riderAssignedOrder.get(offer.order_id);
          if (existingRider && existingRider !== r.id) {
            stats.doubleAssignments++;
            stats.errors.push(`Double assignment detected on ${offer.order_id}: ${existingRider} & ${r.id}`);
          }
          riderAssignedOrder.set(offer.order_id, r.id);

          r.activeOrders.add(offer.order_id);
          if (r.activeOrders.size > r.maxActiveObserved) r.maxActiveObserved = r.activeOrders.size;
          if (r.activeOrders.size > RIDER_CAPACITY) {
            stats.overCapacityViolations++;
            stats.errors.push(`Over capacity for rider ${r.id}: ${r.activeOrders.size} > ${RIDER_CAPACITY}`);
          }

          inFlightDeliveries.push((async () => {
            try {
              await sleep(80);
              const pick = await api(`/api/orders/${offer.order_id}/status`, {
                method: 'POST', token: r.token, body: { status: 'PICKED_UP' },
              });
              if (pick.status !== 200) {
                stats.errors.push(`PICKED_UP failed ${offer.order_id}: ${pick.status} ${pick.text}`);
                return;
              }
              await sleep(POLL_INTERVAL_MS);
              const meta = orderState.get(offer.order_id);
              if (meta) {
                r.lat = (r.lat + meta.deliveryLat) / 2;
                r.lng = (r.lng + meta.deliveryLng) / 2;
                await api(`/api/riders/${r.id}/location`, {
                  method: 'POST', token: r.token, body: { lat: r.lat, lng: r.lng },
                });
                stats.locationPings++;
              }
              let deliveryPin = null;
              if (meta?.customerToken) {
                const detailRes = await api(`/api/orders/${offer.order_id}`, { token: meta.customerToken });
                deliveryPin = detailRes.json?.delivery_pin || null;
              }
              const deliv = await api(`/api/orders/${offer.order_id}/status`, {
                method: 'POST', token: r.token, body: { status: 'DELIVERED', delivery_pin: deliveryPin },
              });
              if (deliv.status === 200) {
                stats.ordersDelivered++;
                if (meta?.readyAtMs) {
                  stats.readyToDeliveredMs.push(Date.now() - meta.readyAtMs);
                }
              } else {
                stats.errors.push(`DELIVERED failed ${offer.order_id}: ${deliv.status} ${deliv.text}`);
              }
            } finally {
              r.activeOrders.delete(offer.order_id);
            }
          })());
        }
      });
      await sleep(POLL_INTERVAL_MS);
    }
    await Promise.allSettled(inFlightDeliveries);
  })();

  // Create, pay, accept, and mark READY all 200 orders in concurrent batches
  const indices = Array.from({ length: TOTAL_ORDERS }, (_, i) => i);
  await mapLimit(indices, ORDER_CONCURRENCY, async i => {
    const cust = customers[i % customers.length];
    const rest = restaurants[i % restaurants.length];
    const deliveryLat = CENTER.lat + (Math.random() - 0.5) * 0.025;
    const deliveryLng = CENTER.lng + (Math.random() - 0.5) * 0.025;
    const total = Number((120 + (i % 35) * 11.25).toFixed(2));

    const t0 = Date.now();
    const createRes = await api('/api/orders', {
      method: 'POST',
      token: cust.token,
      headers: { 'Idempotency-Key': `sim-${tStart}-${i}` },
      body: { restaurant_id: rest.id, total, delivery_lat: deliveryLat, delivery_lng: deliveryLng },
    });
    stats.createLatenciesMs.push(Date.now() - t0);
    if (createRes.status !== 201) {
      stats.errors.push(`Create order #${i}: ${createRes.status} ${createRes.text}`);
      return;
    }
    stats.ordersCreated++;
    const orderId = createRes.json.id;
    orderState.set(orderId, { orderId, customerToken: cust.token, deliveryLat, deliveryLng });

    const whBody = JSON.stringify({
      id: `evt_sim_${tStart}_${i}`,
      type: 'payment.succeeded',
      data: { order_id: orderId, amount: total },
    });
    const whRes = await api('/api/payments/webhook', {
      method: 'POST',
      headers: { 'X-Signature': signWebhook(Math.floor(Date.now() / 1000), whBody) },
      body: whBody,
    });
    if (whRes.status !== 200) {
      stats.errors.push(`Webhook #${i}: ${whRes.status} ${whRes.text}`);
      return;
    }

    const accRes = await api(`/api/orders/${orderId}/status`, {
      method: 'POST', token: rest.token, body: { status: 'ACCEPTED' },
    });
    if (accRes.status !== 200) {
      stats.errors.push(`Accept #${i}: ${accRes.status} ${accRes.text}`);
      return;
    }

    const readyRes = await api(`/api/orders/${orderId}/status`, {
      method: 'POST', token: rest.token, body: { status: 'READY' },
    });
    if (readyRes.status !== 200) {
      stats.errors.push(`Ready #${i}: ${readyRes.status} ${readyRes.text}`);
      return;
    }
    orderState.get(orderId).readyAtMs = Date.now();
    stats.ordersReady++;
  });

  // Wait until all 200 orders reach DELIVERED or timeout
  const deadline = Date.now() + TIMEOUT_MS;
  while (stats.ordersDelivered < TOTAL_ORDERS && Date.now() < deadline) {
    await sleep(300);
  }
  stopBackground = true;
  await Promise.allSettled([moverLoop, riderOfferLoop]);

  // Verify final DB/API state of every created order
  const statusCounts = {};
  let unassignedOrders = 0;
  await mapLimit([...orderState.values()], RIDER_CONCURRENCY, async meta => {
    const res = await api(`/api/orders/${meta.orderId}`, { token: meta.customerToken });
    if (res.status !== 200) {
      stats.errors.push(`Final GET ${meta.orderId}: ${res.status}`);
      return;
    }
    const st = res.json.status;
    statusCounts[st] = (statusCounts[st] || 0) + 1;
    if (!res.json.rider_id) {
      unassignedOrders++;
      stats.errors.push(`Order ${meta.orderId} missing rider_id`);
    }
  });

  const elapsedSec = ((Date.now() - tStart) / 1000).toFixed(2);
  console.log('\n=== Simulation Summary ===');
  console.log(JSON.stringify({
    elapsed_sec: Number(elapsedSec),
    orders_created: stats.ordersCreated,
    orders_ready: stats.ordersReady,
    offers_accepted: stats.offersAccepted,
    orders_delivered: stats.ordersDelivered,
    unassigned_orders: unassignedOrders,
    final_status_counts: statusCounts,
    location_pings_sent: stats.locationPings,
    double_assignments: stats.doubleAssignments,
    over_capacity_violations: stats.overCapacityViolations,
    max_rider_active_observed: Math.max(...riders.map(r => r.maxActiveObserved)),
    create_latency_p50_ms: percentile(stats.createLatenciesMs, 50),
    create_latency_p95_ms: percentile(stats.createLatenciesMs, 95),
    ready_to_delivered_p50_ms: percentile(stats.readyToDeliveredMs, 50),
    ready_to_delivered_p95_ms: percentile(stats.readyToDeliveredMs, 95),
    error_count: stats.errors.length,
  }, null, 2));

  if (stats.errors.length > 0) {
    console.error('Errors (first 10):', stats.errors.slice(0, 10));
    process.exit(1);
  }
  if (stats.ordersDelivered !== TOTAL_ORDERS || stats.doubleAssignments > 0 || stats.overCapacityViolations > 0) {
    process.exit(1);
  }
}

main().catch(err => {
  console.error('Simulator crashed:', err);
  process.exit(1);
});
