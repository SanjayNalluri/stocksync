# StockSync

[![CI](https://github.com/SanjayNalluri/stocksync/actions/workflows/ci.yml/badge.svg)](https://github.com/SanjayNalluri/stocksync/actions/workflows/ci.yml)

A flash-sale order and inventory service in Go. It shows how to sell a limited stock to thousands of buyers at once **without overselling**, without double-charging on retries, and without losing events.

**Live demo:** https://stocksync-production-487d88a9.up.railway.app

![StockSync live dashboard](docs/dashboard.png)

On the live dashboard you can buy a phone, retry the same request (idempotency), and fire 50 buyers at once to watch the stock, the Redis event stream and the rate limiter react in real time.

## The problem

100 phones, thousands of buyers clicking "Buy" at the same second. A naive "read stock → check → write stock" lets many requests read the same stock value before any of them writes, so the shop sells more than it has (a lost-update race condition).

## Results

| Experiment | Result |
|---|---|
| Naive endpoint, 200 concurrent buyers, 100 in stock | **200 sold, oversold by 196** |
| Atomic conditional `UPDATE`, same test | 100 sold, 100 rejected, **oversold 0** |
| `SELECT ... FOR UPDATE` row lock, same test | 100 sold, 100 rejected, **oversold 0** |
| 20 retries with the same `Idempotency-Key` | **1 order created**, 19 replayed, stock dropped by 1 |
| 100 orders through the transactional outbox | 100 events stored, **100 published** to the Redis Stream, 0 pending |
| k6 load test: 0 → 500 virtual users, 15 s | **~3,300 req/s, p95 171 ms, 0% errors, 100 sold, 0 oversold** |
| Live deploy: 200 buyers at once over the internet | **100 sold, 100 sold out, 0 errors, oversold 0** |

## How it works

- **No overselling:** stock is decremented with one atomic statement:
  `UPDATE products SET stock = stock - $1 WHERE id = $2 AND stock >= $1 RETURNING stock`.
  A row-lock version (`SELECT ... FOR UPDATE`) is included for comparison.
- **Idempotency:** `POST /orders` requires an `Idempotency-Key` header. The key is a `UNIQUE` column, and the insert uses `ON CONFLICT DO NOTHING`. A retry returns the original order (`200`, `replayed: true`) instead of creating a new one.
- **Transactional outbox:** the order and its `order.placed` event are written in the same database transaction. A background relay reads unpublished events with `FOR UPDATE SKIP LOCKED` and publishes them to a Redis Stream (at-least-once delivery).
- **Rate limiting:** a Redis fixed-window counter per IP per second (`INCR` + `EXPIRE`). It fails open if Redis is down.
- **Graceful shutdown:** in-flight requests finish before the server exits.
- **Dashboard:** a single HTML page built into the Go binary with `go:embed`, so there is no separate frontend to host.

## Tech stack

Go · Gin · PostgreSQL (pgx) · Redis (go-redis) · Docker · GitHub Actions · k6 · HTML/JavaScript

Deployed on Railway, with Postgres on Neon and Redis on Upstash.

## API

| Method | Path | Notes |
|---|---|---|
| GET | `/` | Live dashboard |
| GET | `/health` | DB and Redis status |
| GET | `/api/stock` | Product, stock left, units sold, oversold (read-only) |
| GET | `/api/events` | 15 newest events from the Redis Stream (read-only) |
| POST | `/orders` | Real endpoint. Header `Idempotency-Key`, body `{"product_id":1,"quantity":1}`. Returns `201` created, `200` replayed, `409` out of stock, or `429` rate-limited. |
| POST | `/orders/naive`, `/orders/atomic`, `/orders/locked` | Experiment endpoints (admin only in production) |
| POST | `/admin/reset` · GET `/admin/stats` · GET `/admin/outbox` | Admin only (`X-Admin-Token` header) |

## Run locally

```bash
docker compose up -d --build
```

Then open http://localhost:8080.

Tests run against a real Postgres:

```bash
docker compose up -d postgres redis
go test ./... -race -v
```

Load tests:

```bash
go run ./loadtest -url http://localhost:8080/orders/naive -n 200
k6 run loadtest/k6_flash_sale.js
```

## Project structure

```
cmd/api/            HTTP server, routes, config
internal/orders/    naive, atomic, locked and idempotent order placement + concurrency tests
internal/outbox/    outbox relay and Redis Stream publisher
internal/httpapi/   rate-limit middleware
internal/db/        Postgres connection pool
web/                dashboard page (embedded into the binary)
migrations/         SQL schema
loadtest/           Go burst tester and k6 script
docs/               screenshots
```

## Known limits

- The fixed-window rate limiter can allow up to 2× the limit across a window boundary. A sliding window would fix this.
- Outbox delivery is at-least-once, so consumers should de-duplicate by `event_id`.