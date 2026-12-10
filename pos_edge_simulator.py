import argparse
import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

import httpx
from dotenv import load_dotenv

load_dotenv()

# =============================================================================
# CONFIGURATION (NFR-01, NFR-04)
# =============================================================================
HUB_BASE_URL = os.getenv("HUB_BASE_URL", "http://127.0.0.1:8000").rstrip("/")
STORE_BRANCH_CODE = "00123"
STORE_TOKEN = os.getenv("STORE_00123_TOKEN", "store-00123-secret-key-2026")
EDGE_OUTBOX_DB = os.getenv("EDGE_OUTBOX_DB", "edge_outbox.db")
PH_TZ = timezone(timedelta(hours=8))

HEADERS = {
    "Authorization": f"Bearer {STORE_TOKEN}",
    "Content-Type": "application/json",
}


# =============================================================================
# LOCAL SQLITE STORE-AND-FORWARD OUTBOX (FR-04 / IG-5 / R-03)
# =============================================================================
def get_outbox_db() -> sqlite3.Connection:
    conn = sqlite3.connect(EDGE_OUTBOX_DB)
    conn.row_factory = sqlite3.Row
    return conn


def init_outbox() -> None:
    with get_outbox_db() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS outbox (
                idempotency_key TEXT PRIMARY KEY,
                payload_json TEXT NOT NULL,
                sent INTEGER DEFAULT 0,
                last_status TEXT DEFAULT 'pending',
                created_at TEXT NOT NULL
            )
            """
        )
        conn.commit()


def enqueue_sale(sale: dict) -> None:
    key = sale["idempotency_key"]
    ts = datetime.now(PH_TZ).isoformat(timespec="seconds")
    with get_outbox_db() as conn:
        conn.execute(
            """
            INSERT OR IGNORE INTO outbox (idempotency_key, payload_json, sent, last_status, created_at)
            VALUES (?, ?, 0, 'queued_local', ?)
            """,
            (key, json.dumps(sale), ts),
        )
        conn.commit()
    print(f"[EDGE OUTBOX] Saved locally: {key}")


def flush_outbox() -> None:
    with get_outbox_db() as conn:
        rows = conn.execute(
            "SELECT idempotency_key, payload_json FROM outbox WHERE sent = 0 ORDER BY rowid LIMIT 50"
        ).fetchall()

    if not rows:
        print("[EDGE OUTBOX] No unsent sales in local buffer.")
        return

    sales = [json.loads(r["payload_json"]) for r in rows]
    batch_payload = {"branch_code": STORE_BRANCH_CODE, "sales": sales}

    print(f"[EDGE AGENT] Flushing {len(sales)} sale(s) to {HUB_BASE_URL}/v1/sales ...")
    try:
        with httpx.Client(timeout=30.0) as client:
            resp = client.post(f"{HUB_BASE_URL}/v1/sales", headers=HEADERS, json=batch_payload)
    except (httpx.ConnectError, httpx.TimeoutException) as exc:
        print(f"[EDGE AGENT] Hub unreachable ({exc}). Sales RETAINED safely in SQLite outbox.")
        return

    print(f"[HUB RESPONSE] HTTP {resp.status_code}")
    try:
        body = resp.json()
        print(json.dumps(body, indent=2))
    except Exception:
        print(resp.text)
        return

    if resp.status_code == 202:
        with get_outbox_db() as conn:
            for item in body.get("results", []):
                key = item["idempotency_key"]
                st = item["status"]
                if st in ("accepted", "duplicate"):
                    conn.execute(
                        "UPDATE outbox SET sent = 1, last_status = ? WHERE idempotency_key = ?",
                        (st, key),
                    )
                else:
                    conn.execute(
                        "UPDATE outbox SET last_status = ? WHERE idempotency_key = ?",
                        (f"rejected: {item.get('reason', '')[:80]}", key),
                    )
            conn.commit()
        print("[EDGE OUTBOX] Accepted/duplicate sales marked sent.")
    elif resp.status_code == 503:
        print("[EDGE OUTBOX] ERP/Hub returned 503. Sales RETAINED in local outbox for retry/recovery.")
    else:
        print(f"[EDGE OUTBOX] Unexpected HTTP {resp.status_code}. Sales retained for inspection.")


# =============================================================================
# SAMPLE PAYLOADS FROM MIDTERM CASE STUDY (APPENDIX B, LISTING B2)
# =============================================================================
def build_tc01_sale() -> dict:
    """Listing B2: 1XL Pizza Slice combo with 0.00 child lines & GCASH tender."""
    return {
        "idempotency_key": "00123-001-00-00012199",
        "or_no": "001-00-00012199",
        "txn_no": "00012245",
        "min": "26031317523502077",
        "pos_time_local": "10/20/2026 13:44:24",
        "business_date": "2026-10-20",
        "guests": 1,
        "senior_pwd_count": 0,
        "lines": [
            {
                "line_no": 1,
                "item_name": "  1xl pizza slice ",  # Intentional extra spaces & lowercase to prove Rule M-1
                "qty": "1.00",
                "unit_price": "109.00",
                "amount": "109.00",
                "vat_flag": "V",
            },
            {
                "line_no": 2,
                "item_name": "18inch Slice Cheesy Burger 95",
                "qty": "1.00",
                "unit_price": "0.00",
                "amount": "0.00",
                "vat_flag": "V",
            },
            {
                "line_no": 3,
                "item_name": "12oz Pink Lychee Lemonade",
                "qty": "1.00",
                "unit_price": "0.00",
                "amount": "0.00",
                "vat_flag": "V",
            },
        ],
        "totals": {
            "total_sales": "109.00",
            "vatable_sales": "97.32",
            "vat_amount": "11.68",
            "vat_exempt_sales": "0.00",
            "zero_rated_sales": "0.00",
        },
        "tenders": [{"type": "GCASH", "amount": "109.00"}],
    }


def build_tc05_outage_sale() -> dict:
    """Midterm TC-02 style combo: 2x Chicken Finger w/ Rice + 2.00 qty 0.00 Lemonade."""
    return {
        "idempotency_key": "00123-001-00-00012200",
        "or_no": "001-00-00012200",
        "txn_no": "00012246",
        "min": "26031317523502077",
        "pos_time_local": "10/20/2026 23:58:10",
        "business_date": "2026-10-20",
        "guests": 2,
        "senior_pwd_count": 0,
        "lines": [
            {
                "line_no": 1,
                "item_name": "Chicken Finger w/ Rice",
                "qty": "2.00",
                "unit_price": "155.00",
                "amount": "310.00",
                "vat_flag": "V",
            },
            {
                "line_no": 2,
                "item_name": "12oz Pink Lychee Lemonade",
                "qty": "2.00",
                "unit_price": "0.00",
                "amount": "0.00",
                "vat_flag": "V",
            },
        ],
        "totals": {
            "total_sales": "310.00",
            "vatable_sales": "276.79",
            "vat_amount": "33.21",
            "vat_exempt_sales": "0.00",
            "zero_rated_sales": "0.00",
        },
        "tenders": [{"type": "CASH", "amount": "310.00"}],
    }


# =============================================================================
# TEST CASE RUNNERS (TC-01 TO TC-05)
# =============================================================================
def run_tc01() -> None:
    print("=== TC-01: HAPPY PATH (CREATE) ===")
    sale = build_tc01_sale()
    enqueue_sale(sale)
    flush_outbox()


def run_tc02() -> None:
    print("=== TC-02: HAPPY PATH (UPDATE) ===")
    key = "00123-001-00-00012199"
    payload = {
        "branch_code": STORE_BRANCH_CODE,
        "guests": 2,
        "tender_type": "GCASH",
        "correction_note": "Cashier updated guest count from 1 to 2 for dine-in table verification",
    }
    print(f"[EDGE AGENT] Sending PUT {HUB_BASE_URL}/v1/sales/{key} ...")
    with httpx.Client(timeout=15.0) as client:
        resp = client.put(f"{HUB_BASE_URL}/v1/sales/{key}", headers=HEADERS, json=payload)
    print(f"[HUB RESPONSE] HTTP {resp.status_code}")
    print(json.dumps(resp.json(), indent=2))


def run_tc03() -> None:
    print("=== TC-03: VALIDATION FAILURE (MISSING MANDATORY FIELDS) ===")
    invalid_batch = {
        "branch_code": STORE_BRANCH_CODE,
        "sales": [
            {
                "idempotency_key": "00123-001-00-00012999",
                # INTENTIONALLY MISSING mandatory 'or_no', 'totals', and 'tenders'
                "txn_no": "00012999",
                "min": "26031317523502077",
                "pos_time_local": "10/20/2026 14:00:00",
                "business_date": "2026-10-20",
                "lines": [
                    {
                        "line_no": 1,
                        "item_name": "1XL Pizza Slice",
                        "qty": "1.00",
                        "unit_price": "109.00",
                        "amount": "109.00",
                        "vat_flag": "V",
                    }
                ],
            }
        ],
    }
    print(f"[EDGE AGENT] Sending malformed payload to {HUB_BASE_URL}/v1/sales ...")
    with httpx.Client(timeout=15.0) as client:
        resp = client.post(f"{HUB_BASE_URL}/v1/sales", headers=HEADERS, json=invalid_batch)
    print(f"[HUB RESPONSE] HTTP {resp.status_code}")
    print(json.dumps(resp.json(), indent=2))


def run_tc04() -> None:
    print("=== TC-04: IDEMPOTENCY CHECK (DUPLICATE SUBMISSION) ===")
    duplicate_batch = {"branch_code": STORE_BRANCH_CODE, "sales": [build_tc01_sale()]}
    print(f"[EDGE AGENT] Re-sending EXACT same sale (00123-001-00-00012199) to {HUB_BASE_URL}/v1/sales ...")
    with httpx.Client(timeout=15.0) as client:
        resp = client.post(f"{HUB_BASE_URL}/v1/sales", headers=HEADERS, json=duplicate_batch)
    print(f"[HUB RESPONSE] HTTP {resp.status_code}")
    print(json.dumps(resp.json(), indent=2))


def run_tc05() -> None:
    print("=== TC-05: CONNECTION OUTAGE SIMULATION ===")
    print("Make sure Odoo 19 is stopped first (docker compose stop odoo)!")
    sale = build_tc05_outage_sale()
    enqueue_sale(sale)
    flush_outbox()


def run_recover() -> None:
    print("=== TC-05 RECOVERY: REPLAYING HUB DLQ & FLUSHING EDGE OUTBOX ===")
    print(f"[OPERATOR] Calling POST {HUB_BASE_URL}/v1/dlq/replay ...")
    with httpx.Client(timeout=30.0) as client:
        resp = client.post(f"{HUB_BASE_URL}/v1/dlq/replay", headers=HEADERS)
    print(f"[DLQ REPLAY RESPONSE] HTTP {resp.status_code}")
    print(json.dumps(resp.json(), indent=2))
    print("\n[EDGE AGENT] Now flushing local SQLite outbox to verify zero duplicates...")
    flush_outbox()


def show_outbox() -> None:
    with get_outbox_db() as conn:
        rows = conn.execute(
            "SELECT idempotency_key, sent, last_status, created_at FROM outbox ORDER BY rowid"
        ).fetchall()
    print("=== EDGE SQLITE OUTBOX ===")
    print(json.dumps([dict(r) for r in rows], indent=2))


def show_hub_endpoint(path: str, title: str) -> None:
    with httpx.Client(timeout=10.0) as client:
        resp = client.get(f"{HUB_BASE_URL}{path}", headers=HEADERS)
    print(f"=== {title} (HTTP {resp.status_code}) ===")
    print(json.dumps(resp.json(), indent=2))


def main() -> None:
    init_outbox()
    parser = argparse.ArgumentParser(
        description="Angel's Pizza Micro Technologies POS + Store Edge Agent Simulator"
    )
    parser.add_argument(
        "command",
        choices=["tc01", "tc02", "tc03", "tc04", "tc05", "recover", "flush", "outbox", "audit", "dlq"],
        help="Test case or utility command to run",
    )
    args = parser.parse_args()

    dispatch = {
        "tc01": run_tc01,
        "tc02": run_tc02,
        "tc03": run_tc03,
        "tc04": run_tc04,
        "tc05": run_tc05,
        "recover": run_recover,
        "flush": flush_outbox,
        "outbox": show_outbox,
        "audit": lambda: show_hub_endpoint("/v1/audit", "HUB AUDIT LOG"),
        "dlq": lambda: show_hub_endpoint("/v1/dlq", "HUB DEAD-LETTER QUEUE"),
    }
    dispatch[args.command]()


if __name__ == "__main__":
    try:
        main()
    except httpx.ConnectError as exc:
        print(f"[ERROR] Could not connect to Hub at {HUB_BASE_URL}: {exc}")
        sys.exit(1)