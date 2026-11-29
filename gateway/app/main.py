import asyncio
import hashlib
import json
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import aio_pika
import asyncpg
import httpx
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field
from redis.asyncio import Redis


DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://loan:loan@localhost:5432/loan")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://loan:loan@localhost:5672/")
KYC_URL = os.getenv("KYC_URL", "http://localhost:8001/kyc")
BUREAU_URL = os.getenv("BUREAU_URL", "http://localhost:8001/bureau")
PROVIDER_TIMEOUT = float(os.getenv("PROVIDER_TIMEOUT_SECONDS", "1.5"))
RATE_LIMIT_PER_MINUTE = int(os.getenv("RATE_LIMIT_PER_MINUTE", "30"))


class LoanApplication(BaseModel):
    applicant_id: str = Field(min_length=1, max_length=100)
    full_name: str = Field(min_length=1, max_length=200)
    tax_id: str = Field(min_length=4, max_length=40)
    requested_amount: float = Field(gt=0)
    tenure_months: int = Field(gt=0, le=360)
    monthly_income: float = Field(gt=0)
    device_fingerprint: str = Field(min_length=1, max_length=200)


class Dependencies:
    pool: asyncpg.Pool | None = None
    redis: Redis | None = None
    rabbit: aio_pika.RobustConnection | None = None


deps = Dependencies()


async def init_db() -> None:
    if not deps.pool:
        return
    await deps.pool.execute("""
      CREATE TABLE IF NOT EXISTS loan_applications (
        application_id TEXT PRIMARY KEY,
        idempotency_key TEXT UNIQUE NOT NULL,
        applicant_id TEXT NOT NULL,
        decision TEXT NOT NULL,
        risk_score DOUBLE PRECISION NOT NULL,
        bureau_cache_hit BOOLEAN NOT NULL,
        audit_reference TEXT NOT NULL,
        created_at TIMESTAMPTZ NOT NULL
      )
    """)


async def publish_event(event: dict) -> None:
    if not deps.rabbit:
        return
    channel = await deps.rabbit.channel(publisher_confirms=True)
    exchange = await channel.declare_exchange("loan.events", aio_pika.ExchangeType.DIRECT, durable=True)
    auto_queue = await channel.declare_queue("loan.auto", durable=True)
    manual_queue = await channel.declare_queue("loan.manual", durable=True)
    await channel.declare_queue("loan.events.dlq", durable=True)
    await channel.declare_queue(
        "loan.manual.retry.5s",
        durable=True,
        arguments={
            "x-message-ttl": 5000,
            "x-dead-letter-exchange": "loan.events",
            "x-dead-letter-routing-key": "loan.manual",
        },
    )
    await auto_queue.bind(exchange, routing_key="loan.auto")
    await manual_queue.bind(exchange, routing_key="loan.manual")
    score = event["risk_score"]
    routing_key = "loan.auto" if score < 35 else "loan.manual"
    message = aio_pika.Message(json.dumps(event).encode(), delivery_mode=aio_pika.DeliveryMode.PERSISTENT)
    await exchange.publish(message, routing_key=routing_key)
    await channel.close()


def cache_key(payload: LoanApplication) -> str:
    # The digest includes all verification inputs without storing them in Redis.
    normalized = json.dumps(payload.model_dump(), sort_keys=True, separators=(",", ":"))
    return "bureau-cache:" + hashlib.sha256(normalized.encode()).hexdigest()


async def provider_call(client: httpx.AsyncClient, url: str, payload: dict) -> dict:
    response = await client.post(url, json=payload, timeout=PROVIDER_TIMEOUT)
    response.raise_for_status()
    return response.json()


async def verify(payload: LoanApplication) -> tuple[dict, dict, bool]:
    assert deps.redis
    key = cache_key(payload)
    cached = await deps.redis.get(key)
    if cached:
        bureau = json.loads(cached)
        cache_hit = True
    else:
        cache_hit = False
        bureau = None
    provider_payload = payload.model_dump()
    async with httpx.AsyncClient() as client:
        kyc_task = provider_call(client, KYC_URL, provider_payload)
        bureau_task = asyncio.sleep(0, result=bureau) if bureau else provider_call(client, BUREAU_URL, provider_payload)
        try:
            kyc, bureau = await asyncio.gather(kyc_task, bureau_task)
        except (httpx.HTTPError, asyncio.TimeoutError):
            raise RuntimeError("provider_unavailable")
    if not cache_hit:
        await deps.redis.set(key, json.dumps(bureau), ex=900)
    return kyc, bureau, cache_hit


def score(kyc: dict, bureau: dict, payload: LoanApplication) -> float:
    risk = float(bureau.get("risk_score", 50))
    if not kyc.get("match", False):
        risk += 35
    if payload.requested_amount > payload.monthly_income * 10:
        risk += 15
    return min(100.0, round(risk, 2))


@asynccontextmanager
async def lifespan(_: FastAPI):
    for attempt in range(20):
        try:
            deps.pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
            deps.redis = Redis.from_url(REDIS_URL, decode_responses=True)
            await deps.redis.ping()
            deps.rabbit = await aio_pika.connect_robust(RABBITMQ_URL)
            await init_db()
            break
        except Exception:
            if deps.pool:
                await deps.pool.close()
                deps.pool = None
            if deps.redis:
                await deps.redis.aclose()
                deps.redis = None
            if deps.rabbit:
                await deps.rabbit.close()
                deps.rabbit = None
            if attempt == 19:
                raise
            await asyncio.sleep(1)
    yield
    if deps.pool:
        await deps.pool.close()
    if deps.redis:
        await deps.redis.aclose()
    if deps.rabbit:
        await deps.rabbit.close()


app = FastAPI(title="Loan Fraud Triage Gateway", version="0.1.0", lifespan=lifespan)


@app.get("/health")
async def health() -> dict:
    return {"status": "ok"}


@app.post("/api/v1/loans/apply")
async def apply_loan(payload: LoanApplication, x_idempotency_key: str = Header(..., min_length=8)) -> dict:
    assert deps.redis
    existing = await deps.redis.get("idempotency:" + x_idempotency_key)
    if existing:
        result = json.loads(existing)
        result["idempotency_hit"] = True
        return result
    rate_key = "rate-limit:" + hashlib.sha256(payload.applicant_id.encode()).hexdigest()
    request_count = await deps.redis.incr(rate_key)
    if request_count == 1:
        await deps.redis.expire(rate_key, 60)
    if request_count > RATE_LIMIT_PER_MINUTE:
        raise HTTPException(status_code=429, detail="applicant rate limit exceeded")
    lock = deps.redis.lock("idempotency-lock:" + x_idempotency_key, timeout=10)
    acquired = await lock.acquire(blocking_timeout=3)
    if not acquired:
        raise HTTPException(status_code=409, detail="request is already being processed")
    try:
        existing = await deps.redis.get("idempotency:" + x_idempotency_key)
        if existing:
            result = json.loads(existing)
            result["idempotency_hit"] = True
            return result
        started = time.perf_counter()
        try:
            kyc, bureau, cache_hit = await verify(payload)
            risk_score = score(kyc, bureau, payload)
            decision = "APPROVED" if risk_score < 35 else "PENDING_MANUAL_REVIEW"
        except RuntimeError:
            risk_score = 100.0
            decision = "PENDING_MANUAL_REVIEW"
            cache_hit = False
        application_id = "LN-" + uuid.uuid4().hex[:12].upper()
        result = {
            "application_id": application_id,
            "decision": decision,
            "risk_score": risk_score,
            "latency_ms": round((time.perf_counter() - started) * 1000, 2),
            "bureau_cache_hit": cache_hit,
            "idempotency_hit": False,
            "audit_reference": "AUD-" + uuid.uuid4().hex[:10].upper(),
            "next_step": "Disbursal event published to core banking queue." if decision == "APPROVED" else "Routed to underwriter review queue.",
        }
        if deps.pool:
            await deps.pool.execute("INSERT INTO loan_applications VALUES($1,$2,$3,$4,$5,$6,$7,$8)", application_id, x_idempotency_key, payload.applicant_id, decision, risk_score, cache_hit, result["audit_reference"], datetime.now(timezone.utc))
        await deps.redis.set("idempotency:" + x_idempotency_key, json.dumps(result), ex=86400)
        await publish_event({**result, "applicant_id": payload.applicant_id})
        return result
    finally:
        await lock.release()
