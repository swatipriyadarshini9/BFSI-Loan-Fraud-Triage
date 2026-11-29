# Real-Time BFSI Loan & Fraud Triage Gateway

Runnable local MVP for a digital-lending triage flow. The measurable target is sub-2-second automated decisions under the included mock-provider latency; the 35% vendor-cost reduction is a hypothesis to validate by comparing outbound provider calls with and without Redis caching/idempotency.

## Run locally

```bash
docker compose up -d --build
```

- Gateway Swagger UI: http://localhost:8000/docs
- Mock providers: http://localhost:8001/docs
- RabbitMQ dashboard: http://localhost:15672 (`loan` / `loan`)

Submit a request with `X-Idempotency-Key`. Repeating the same key returns the original decision with `idempotency_hit: true`. A different key for the same applicant payload can use the bureau cache and returns `bureau_cache_hit: true`.

## Demo cases

- Normal approval: any ordinary `tax_id` such as `ABCDE1234F`.
- Manual review: `tax_id` `MISMATCH000` or `HIGHRI000`.
- Provider fallback: `tax_id` `ERROR000` or `TIMEOUT000`; the gateway returns `PENDING_MANUAL_REVIEW`.

## Acceptance criteria

- Concurrent requests with one idempotency key create one application and one provider call set.
- Provider KYC and bureau calls run concurrently.
- Bureau cache TTL is 15 minutes; idempotency retention is 24 hours.
- Risk score below 35 routes to `loan.auto`; 35 or above routes to `loan.manual`.
- RabbitMQ messages are durable and publisher-confirmed.
- Applicant requests are limited to 30 per minute using Redis.
- RabbitMQ includes a durable five-second retry queue and a durable DLQ topology for downstream consumers.
- Raw tax IDs are not written to application logs.
- Latency and provider-call counts are measured in tests/load runs before claiming business impact.
