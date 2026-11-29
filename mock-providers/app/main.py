import asyncio

from fastapi import FastAPI, HTTPException

app = FastAPI(title="Mock KYC and Credit Bureau")


@app.post("/kyc")
async def kyc(payload: dict) -> dict:
    await asyncio.sleep(0.20)
    if payload.get("tax_id") == "MISMATCH000":
        return {"match": False, "provider_reference": "kyc-mismatch"}
    return {"match": True, "provider_reference": "kyc-ok"}


@app.post("/bureau")
async def bureau(payload: dict) -> dict:
    await asyncio.sleep(0.30)
    if payload.get("tax_id") == "TIMEOUT000":
        await asyncio.sleep(3)
    if payload.get("tax_id") == "ERROR000":
        raise HTTPException(status_code=503, detail="simulated bureau outage")
    if payload.get("tax_id") == "HIGHRI000":
        return {"risk_score": 70, "provider_reference": "bureau-high-risk"}
    return {"risk_score": 18, "provider_reference": "bureau-ok"}
