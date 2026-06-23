"""
uploader.py — Machine A (Jetson Orin Nano)

Reads unsynced rows from SQLite and POSTs them in batches to the
receiver endpoint on Machine B. Marks rows synced=1 on success.
Retries with exponential backoff on failure; leaves rows pending
if all retries fail so they are picked up next cycle.
"""

import sqlite3
import requests
import logging
import time
import json
from typing import Any

# ── Config ────────────────────────────────────────────────────────────────────
SQLITE_PATH   = "/home/nano/data/sensor.db"
SERVER_URL    = "http://<machine_b_public_ip>:8000/ingest"
API_KEY       = "change-this-before-deployment"   # must match receiver.py
BATCH_SIZE    = 100     # rows per HTTP request
RETRY_LIMIT   = 3
POLL_INTERVAL = 30      # seconds between sync cycles

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger(__name__)


def fetch_pending(conn: sqlite3.Connection, limit: int) -> list[dict[str, Any]]:
    """Read rows not yet marked as synced, oldest first."""
    conn.row_factory = sqlite3.Row
    cur = conn.execute(
        """
        SELECT id, person_id,
               ang_x, ang_y, ang_z,
               lin_x, lin_y, lin_z,
               recorded_at, extra_data
        FROM imu_records
        WHERE synced = 0
        ORDER BY id ASC
        LIMIT ?
        """,
        (limit,)
    )
    rows = []
    for row in cur.fetchall():
        d = dict(row)
        if d["extra_data"] is not None:
            try:
                d["extra_data"] = json.loads(d["extra_data"])
            except json.JSONDecodeError:
                log.warning(f"Row {d['id']}: extra_data is not valid JSON, sending as null")
                d["extra_data"] = None
        rows.append(d)
    return rows


def mark_synced(conn: sqlite3.Connection, ids: list[int]) -> None:
    """Mark a list of row IDs as successfully synced."""
    placeholders = ",".join("?" * len(ids))
    conn.execute(
        f"UPDATE imu_records SET synced = 1 WHERE id IN ({placeholders})",
        ids
    )
    conn.commit()


def send_batch(rows: list[dict]) -> bool:
    """POST a batch to Machine B. Returns True on success."""
    for attempt in range(1, RETRY_LIMIT + 1):
        try:
            resp = requests.post(
                SERVER_URL,
                json={"rows": rows},
                headers={"X-API-Key": API_KEY},
                timeout=10
            )
            if resp.status_code == 200:
                return True
            log.warning(f"Attempt {attempt}: HTTP {resp.status_code} — {resp.text}")
        except requests.exceptions.ConnectionError as e:
            log.warning(f"Attempt {attempt}: connection failed — {e}")
        except requests.exceptions.Timeout:
            log.warning(f"Attempt {attempt}: request timed out")

        time.sleep(2 ** attempt)   # exponential backoff: 2s, 4s, 8s

    log.error("All retry attempts failed. Rows remain pending.")
    return False


def sync_once(db_path: str) -> None:
    with sqlite3.connect(db_path) as conn:
        rows = fetch_pending(conn, BATCH_SIZE)
        if not rows:
            log.info("No pending rows.")
            return

        log.info(f"Sending {len(rows)} rows (id {rows[0]['id']}–{rows[-1]['id']})...")
        if send_batch(rows):
            mark_synced(conn, [r["id"] for r in rows])
            log.info(f"Synced {len(rows)} rows.")
        else:
            log.error("Batch not sent; rows remain pending for next cycle.")


if __name__ == "__main__":
    log.info("Uploader started.")
    while True:
        try:
            sync_once(SQLITE_PATH)
        except Exception as e:
            log.exception(f"Unexpected error in sync cycle: {e}")
        time.sleep(POLL_INTERVAL)
