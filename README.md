# Webhook Delivery & Retry Engine

[![CI](https://github.com/deepshika21/webhook-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/deepshika21/webhook-engine/actions/workflows/ci.yml)

A reliable backend service for delivering signed webhooks—inspired by Stripe and Svix.

## What It Does (In Plain English)
When an app finishes something important (like a payment succeeding), it needs to notify other apps right away. Instead of making the user wait or losing the notification if the receiving server is temporarily down, this engine:

1. **Accepts the event immediately** and deduplicates accidental double-sends using `Idempotency-Key`.
2. **Queues the job in Redis** so the API stays fast.
3. **Signs every payload with HMAC-SHA256** (`X-Webhook-Signature`) so receivers can verify it wasn't tampered with.
4. **Retries failures with exponential backoff + jitter** (`5s -> 10s -> 20s ...`) using a Redis Sorted Set (`ZSET`).
5. **Parks exhausted failures in a Dead-Letter Queue (DLQ)** so nothing is lost and failed deliveries can be replayed with one API call.

## Architecture

```mermaid
flowchart LR
    Producer["Producer App"] -->|"POST /events + Idempotency-Key"| API["FastAPI Service"]
    API -->|"Save Event + Deliveries"| PG["PostgreSQL"]
    API -->|"RPUSH delivery_id"| RQ["Redis Queue"]
    Worker["Delivery Worker"] -->|"BLPOP + Promote ZSET Retries"| RQ
    Worker -->|"POST signed JSON"| Receiver["Customer Endpoint"]
    Receiver -->|"5xx / Timeout"| Worker
    Worker -->|"ZADD next_retry_at"| RQ
    Worker -->|"Max Retries Reached -> DLQ"| PG
```

## Quick Start (Docker Compose)

```bash
docker compose up --build
```

Open interactive Swagger UI at: `http://localhost:8000/docs`

### Example Flow
1. **Register an endpoint:** `POST /endpoints` with `{"url": "https://httpbin.org/post", "event_types": ["order.paid"]}` (save the returned `secret`).
2. **Publish an event:** `POST /events` with header `Idempotency-Key: evt-001` and body `{"event_type": "order.paid", "payload": {"order_id": "123"}}`.
3. **Inspect delivery attempts:** `GET /deliveries/{delivery_id}`.
4. **Replay dead-lettered jobs:** `GET /dlq` and `POST /dlq/{delivery_id}/replay`.

## Running Tests Locally

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
pytest -v
```

## Load Testing (Locust)

```bash
locust -f benchmarks/locustfile.py --host http://localhost:8000
```

### Measured Local Benchmarks (`POST /events`, Docker Compose, 50 Concurrent Users)

Adding `--workers 4` in `Dockerfile`, Redis pipeline batch enqueueing (`enqueue_many`), and removing the redundant post-commit `SELECT` yielded **3× higher throughput** and **66% lower p95 latency**:

| Metric | Before (1 Worker) | After (4 Workers + Pipeline) | Change |
| --- | --- | --- | --- |
| Total Requests | 754 | 2,084 | — |
| Failure Rate | 0% (0 fails) | 0% (0 fails) | 0% failures |
| Throughput | 50.2 RPS | 150.8 RPS | **3.0× faster** |
| Median Latency | 770 ms | 140 ms | **-81.8%** |
| p95 Latency | 1,300 ms | 440 ms | **-66.2%** |
| p99 Latency | 1,600 ms | 510 ms | **-68.1%** |
| Average Latency | 753.37 ms | 181.37 ms | **-75.9%** |
| Min / Max Latency | 23 ms / 1,870 ms | 28 ms / 657 ms | — |

