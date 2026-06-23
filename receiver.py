"""
receiver.py — Machine B (Ubuntu Server)

FastAPI endpoint that receives IMU data batches from Machine A and
writes them to PostgreSQL. Uses ON CONFLICT DO NOTHING so re-sent
batches (e.g. after a crash on A) are safe — no duplicates inserted.
"""

import psycopg2
import psycopg2.extras
import json
import logging
from fastapi import FastAPI, HTTPException, Header
from pydantic import BaseModel, Field
from typing import Any
import uvicorn

# ── Config ────────────────────────────────────────────────────────────────────
DB_CONFIG = {
    "host":     "localhost",
    "dbname":   "motiondb",
    "user":     "svc_ingest",           # low-privilege dedicated user
    "password": "yourpassword",
    "port":     5432,
}
API_KEY = "change-this-before-deployment"   # must match uploader.py

REQUIRED_FIELDS = {
    "id", "person_id",
    "ang_x", "ang_y", "ang_z",
    "lin_x", "lin_y", "lin_z",
    "recorded_at",
}

app = FastAPI()
log = logging.getLogger("receiver")
logging.basicConfig(level=logging.INFO)


class IngestPayload(BaseModel):
    rows: list[dict[str, Any]] = Field(..., min_length=1, max_length=500)


@app.post("/ingest")
def ingest(payload: IngestPayload, x_api_key: str = Header(...)):
    # ── Auth ──────────────────────────────────────────────────────────────────
    if x_api_key != API_KEY:
        raise HTTPException(403, "Forbidden")

    rows = payload.rows

    # ── Validate ──────────────────────────────────────────────────────────────
    for i, row in enumerate(rows):
        missing = REQUIRED_FIELDS - row.keys()
        if missing:
            raise HTTPException(400, f"Row {i} missing fields: {missing}")

    # ── Write ─────────────────────────────────────────────────────────────────
    try:
        with psycopg2.connect(**DB_CONFIG) as conn:
            with conn.cursor() as cur:
                psycopg2.extras.execute_values(
                    cur,
                    """
                    INSERT INTO imu_records
                        (id, person_id,
                         ang_x, ang_y, ang_z,
                         lin_x, lin_y, lin_z,
                         recorded_at, extra_data)
                    VALUES %s
                    ON CONFLICT (id) DO NOTHING
                    """,
                    [
                        (
                            r["id"],
                            r["person_id"],
                            r["ang_x"], r["ang_y"], r["ang_z"],
                            r["lin_x"], r["lin_y"], r["lin_z"],
                            r["recorded_at"],
                            json.dumps(r["extra_data"]) if r.get("extra_data") else None,
                        )
                        for r in rows
                    ],
                    template="(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)"
                )
                inserted = cur.rowcount
            conn.commit()

    except psycopg2.Error as e:
        log.error(f"DB write failed: {e}")
        raise HTTPException(500, "Database write failed.")

    log.info(f"Received {len(rows)} rows, inserted {inserted} (duplicates ignored).")
    return {"status": "ok", "received": len(rows), "inserted": inserted}


if __name__ == "__main__":
    # Bind to 0.0.0.0 to accept external connections.
    # Consider placing nginx in front for TLS termination.
    uvicorn.run(app, host="0.0.0.0", port=8000)
