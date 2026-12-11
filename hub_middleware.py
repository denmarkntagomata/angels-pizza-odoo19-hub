import asyncio
import json
import os
import re
import sqlite3
import time
import uuid
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

import httpx
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel

load_dotenv()

# ---------------------------------------------------------------------------
# Configuration (NFR-01 & NFR-04: Externalized via .env / Cloud Env Vars)
# ---------------------------------------------------------------------------
STORE_API_TOKEN = os.getenv("STORE_API_TOKEN", "").strip()
ODOO_URL = os.getenv("ODOO_URL", "http://localhost:8069").rstrip("/")
ODOO_DB = os.getenv("ODOO_DB", "angels_pizza").strip()
ODOO_API_KEY = os.getenv("ODOO_API_KEY", "").strip()
AUTO_CONFIRM_ORDERS = os.getenv("AUTO_CONFIRM_ORDERS", "true").lower() == "true"
DEMO_MODE = os.getenv("DEMO_MODE", "false").lower() == "true"
DB_PATH = os.getenv("DB_PATH", "hub_ledger.db")

PH_TZ = timezone(timedelta(hours=8))
BASE_DIR = Path(__file__).resolve().parent

# Demo mode in-memory simulated Odoo state (used when DEMO_MODE=true on SnapDeploy)
_demo_order_seq = 1000
_demo_orders: Dict[int, Dict[str, Any]] = {}
_demo_products = [
    {"id": 101, "name": "1XL Pizza Slice", "list_price": 109.00, "default_code": "AP-1XL-SLICE"},
    {"id": 102, "name": "18inch Slice Cheesy Burger 95", "list_price": 0.00, "default_code": "AP-SLICE-CB"},
    {"id": 103, "name": "12oz Pink Lychee Lemonade", "list_price": 0.00, "default_code": "AP-DRK-LYCHEE"},
    {"id": 104, "name": "Creamy Spinach Dip (Medium)", "list_price": 399.00, "default_code": "AP-CSD-MED"},
    {"id": 105, "name": "All Meat (Big Family)", "list_price": 699.00, "default_code": "AP-AM-BIG"},
]

# Simple sliding-window rate limiter (5 req/sec protection)
_request_timestamps: List[float] = []
RATE_LIMIT_PER_SEC = 5

# Default Finals Checklist for Team PIZZOLAR (M1-M6)
DEFAULT_CHECKLIST = [
    # M1 - Tagomata, Denmark
    ("M1-1", "M1", "Tagomata, Denmark", "Mapping & Data Lead", "System & Testing",
     "Sync Odoo 19 Product Master & verify Kit-BOMs",
     "Click 'Sync Odoo Products' and verify '18inch Slice Cheesy Burger 95' & '12oz Pink Lychee Lemonade' deplete ingredients in Odoo 19 without double-depleting the parent slice."),
    ("M1-2", "M1", "Tagomata, Denmark", "Mapping & Data Lead", "System & Testing",
     "Verify TC-01 Combo Grouping (M-1 / M-3 / FR-07)",
     "Run TC-01 and capture screenshots of the confirmed Odoo 19 Sales Order + Delivery Order showing raw ingredient depletion."),
    ("M1-3", "M1", "Tagomata, Denmark", "Mapping & Data Lead", "Documentation & Presentation",
     "Finalize Section 4.2 Data Mapping Matrix & Presentation Demo",
     "Complete field-level transformation matrix in the Finals PDF, record M1's presentation segment (<30 min total), and submit Individual Peer Feedback Form."),

    # M2 - Rabanillo, Ashley Rianne
    ("M2-1", "M2", "Rabanillo, Ashley Rianne", "Adapter Developer", "System & Testing",
     "Validate Canonical POS Payload & ISO-8601 Timezone (M-6)",
     "Use POS Simulator to confirm local POS timestamps convert cleanly to UTC+08:00 ISO-8601 format."),
    ("M2-2", "M2", "Rabanillo, Ashley Rianne", "Adapter Developer", "System & Testing",
     "Execute & Document TC-03 Validation Failure (HTTP 400)",
     "Run TC-03 (missing mandatory fields) and capture screenshot proving clean HTTP 400 rejection with zero ERP corruption."),
    ("M2-3", "M2", "Rabanillo, Ashley Rianne", "Adapter Developer", "Documentation & Presentation",
     "Complete Section 4.1 Interface Catalog & Sample Payloads",
     "Document INT-001/INT-004 specs and sanitized input/output JSON payloads in the Finals PDF, record M2's presentation part, and submit Peer Feedback Form."),

    # M3 - Mina, Chris Ivan
    ("M3-1", "M3", "Mina, Chris Ivan", "Hub Developer", "System & Testing",
     "Execute & Document TC-02 Update & TC-04 Idempotency",
     "Run TC-02 (update without duplicate) and TC-04 (resend exact key) and verify only 1 Sales Order exists in Odoo 19."),
    ("M3-2", "M3", "Mina, Chris Ivan", "Hub Developer", "System & Testing",
     "Verify Structured Audit Log (NFR-03) & Rate Protection",
     "Confirm Logs & Queues displays Timestamp, Correlation_ID, Source, Target, Status, and Error_Detail for every transaction."),
    ("M3-3", "M3", "Mina, Chris Ivan", "Hub Developer", "Documentation & Presentation",
     "Complete Section 3.2 Hub-and-Spoke Pattern & Presentation",
     "Explain FastAPI middleware architecture & idempotency ledger in the Finals PDF + video presentation, and submit Peer Feedback Form."),

    # M4 - Soriano, Andrea Gail
    ("M4-1", "M4", "Soriano, Andrea Gail", "Edge & Infra Lead", "System & Testing",
     "Verify Docker / Odoo 19 & Hub Health Monitoring",
     "Check Hub Middleware and Odoo 19 ERP status indicators (GET /api/health) and confirm Docker Compose environment readiness."),
    ("M4-2", "M4", "Soriano, Andrea Gail", "Edge & Infra Lead", "System & Testing",
     "Execute & Document TC-05 Connection Outage & DLQ Replay",
     "Run TC-05 (simulated outage -> 3 retries -> HTTP 503 -> Dead-Letter Queue), then click Replay in Logs & Queues to prove zero data loss."),
    ("M4-3", "M4", "Soriano, Andrea Gail", "Edge & Infra Lead", "Documentation & Presentation",
     "Complete Section 5.2 Error Recovery & Section 5.3 Tech Stack",
     "Document retry/DLQ runbook and Docker deployment architecture in the Finals PDF, record M4's video segment, and submit Peer Feedback Form."),

    # M5 - Pamesa, Phoebe
    ("M5-1", "M5", "Pamesa, Phoebe", "Reconciliation & UAT Lead", "System & Testing",
     "Verify Daily Branch Reconciliation (FR-12 / PHP 0.00 Variance)",
     "Open Products & Recon after running sales and capture screenshot showing POS Total = Odoo ERP Total (Variance: PHP 0.00)."),
    ("M5-2", "M5", "Pamesa, Phoebe", "Reconciliation & UAT Lead", "System & Testing",
     "Test Unmapped Item -> Exception Queue Resolution",
     "Send the 'Unmapped Item' preset from POS Simulator, open Logs & Queues -> Exception Queue, and map it to an Odoo SKU."),
    ("M5-3", "M5", "Pamesa, Phoebe", "Reconciliation & UAT Lead", "Documentation & Presentation",
     "Complete Section 1 Business Context, UAT Sign-Off & Presentation",
     "Ensure Executive Summary & Scope align with the Midterm study in the Finals PDF, record M5's video part, and submit Peer Feedback Form."),

    # M6 - Duyugan, Aniewent Sharbel
    ("M6-1", "M6", "Duyugan, Aniewent Sharbel", "Testing & Security Lead", "System & Testing",
     "Verify NFR-01 Auth Security (HTTP 401) & NFR-02 Latency (<5s)",
     "Test an unauthenticated call (expects HTTP 401), confirm zero hardcoded secrets in GitHub, and verify average latency is under 5,000 ms."),
    ("M6-2", "M6", "Duyugan, Aniewent Sharbel", "Testing & Security Lead", "Documentation & Presentation",
     "Compile Section 6.1 Test Suite Evidence (TC-01 to TC-05)",
     "Gather all screenshots from M1-M5, mark TC-01 to TC-05 as Pass in the Finals Technical Design PDF, and verify formatting."),
    ("M6-3", "M6", "Duyugan, Aniewent Sharbel", "Testing & Security Lead", "Documentation & Presentation",
     "Coordinate <30-Min Presentation Upload & Final Submission",
     "Ensure all 6 members appear in the recorded video (<30 mins), upload to Google Drive/YouTube, and submit PDF + Peer Feedback Forms on time."),
]

app = FastAPI(
    title="Angel's Pizza Integration Hub (INT-01 / INT-04)",
    version="1.1.0",
    description="Hub-and-spoke FastAPI middleware bridging Micro Technologies POS to Odoo 19 ERP.",
)


# ---------------------------------------------------------------------------
# Database Initialization
# ---------------------------------------------------------------------------
def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def now_ph_iso() -> str:
    return datetime.now(PH_TZ).isoformat(timespec="seconds")


def init_db() -> None:
    conn = get_db()
    cur = conn.cursor()
    cur.executescript(
        """
        CREATE TABLE IF NOT EXISTS products (
            odoo_id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            normalized_name TEXT NOT NULL,
            list_price REAL DEFAULT 0.0,
            default_code TEXT DEFAULT '',
            synced_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS cross_reference (
            pos_name_norm TEXT PRIMARY KEY,
            pos_name_raw TEXT NOT NULL,
            odoo_product_id INTEGER NOT NULL,
            odoo_product_name TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS sales_ledger (
            idempotency_key TEXT PRIMARY KEY,
            branch_code TEXT NOT NULL,
            or_no TEXT NOT NULL,
            txn_no TEXT NOT NULL,
            pos_datetime_iso TEXT NOT NULL,
            tender_type TEXT NOT NULL,
            total_amount REAL NOT NULL,
            odoo_order_id INTEGER,
            odoo_order_name TEXT,
            status TEXT NOT NULL,
            latency_ms REAL DEFAULT 0.0,
            payload_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS audit_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT NOT NULL,
            correlation_id TEXT NOT NULL,
            source_system TEXT NOT NULL,
            target_system TEXT NOT NULL,
            status TEXT NOT NULL,
            http_status INTEGER NOT NULL,
            latency_ms REAL DEFAULT 0.0,
            error_detail TEXT DEFAULT ''
        );

        CREATE TABLE IF NOT EXISTS dlq (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            idempotency_key TEXT NOT NULL,
            correlation_id TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            error_detail TEXT NOT NULL,
            retry_count INTEGER DEFAULT 3,
            status TEXT DEFAULT 'PENDING',
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS exception_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            idempotency_key TEXT NOT NULL,
            raw_item_name TEXT NOT NULL,
            normalized_name TEXT NOT NULL,
            status TEXT DEFAULT 'OPEN',
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS team_checklist (
            id TEXT PRIMARY KEY,
            member_code TEXT NOT NULL,
            member_name TEXT NOT NULL,
            role TEXT NOT NULL,
            category TEXT NOT NULL,
            title TEXT NOT NULL,
            detail TEXT NOT NULL,
            completed INTEGER DEFAULT 0,
            updated_at TEXT DEFAULT ''
        );
        """
    )

    for task in DEFAULT_CHECKLIST:
        cur.execute(
            """
            INSERT OR IGNORE INTO team_checklist
            (id, member_code, member_name, role, category, title, detail, completed, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, 0, '')
            """,
            task,
        )

    conn.commit()
    conn.close()


init_db()


# ---------------------------------------------------------------------------
# Helpers: Normalization, Timezone, Auth, Audit Logging
# ---------------------------------------------------------------------------
def normalize_name(text: str) -> str:
    cleaned = re.sub(r"[^a-z0-9]+", " ", (text or "").lower()).strip()
    return re.sub(r"\s+", " ", cleaned)


def parse_pos_datetime(raw_dt: str) -> str:
    """FR-02 / M-6: Convert local POS timestamps without timezone to ISO-8601 +08:00."""
    raw = (raw_dt or "").strip()
    if not raw:
        raise ValueError("Missing pos_datetime")

    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=PH_TZ)
        else:
            dt = dt.astimezone(PH_TZ)
        return dt.isoformat(timespec="seconds")
    except ValueError:
        pass

    formats = [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%m/%d/%Y %H:%M:%S",
        "%m/%d/%Y %I:%M %p",
        "%d/%m/%Y %H:%M:%S",
    ]
    for fmt in formats:
        try:
            dt = datetime.strptime(raw, fmt).replace(tzinfo=PH_TZ)
            return dt.isoformat(timespec="seconds")
        except ValueError:
            continue
    raise ValueError(f"Unparseable POS timestamp: '{raw}'")


def log_audit(
    correlation_id: str,
    status: str,
    http_status: int,
    latency_ms: float = 0.0,
    error_detail: str = "",
    source_system: str = "MicroTech-POS-00123",
    target_system: str = "Odoo-19-ERP",
) -> None:
    conn = get_db()
    conn.execute(
        """
        INSERT INTO audit_log
        (timestamp, correlation_id, source_system, target_system, status, http_status, latency_ms, error_detail)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            now_ph_iso(),
            correlation_id,
            source_system,
            target_system,
            status,
            http_status,
            round(latency_ms, 1),
            error_detail,
        ),
    )
    conn.commit()
    conn.close()


def verify_store_token(authorization: Optional[str] = Header(default=None)) -> str:
    """NFR-01: Authenticated Bearer token access; no hardcoded credentials."""
    if not authorization or not authorization.lower().startswith("bearer "):
        log_audit(f"AUTH-{uuid.uuid4().hex[:8]}", "UNAUTHORIZED", 401, 0.0, "Missing Bearer token")
        raise HTTPException(status_code=401, detail="Missing or invalid Authorization Bearer token.")

    token = authorization.split(" ", 1)[1].strip()
    if STORE_API_TOKEN:
        if token != STORE_API_TOKEN:
            log_audit(f"AUTH-{uuid.uuid4().hex[:8]}", "UNAUTHORIZED", 401, 0.0, "Invalid store API token")
            raise HTTPException(status_code=401, detail="Invalid Store API Token.")
    elif DEMO_MODE:
        if not token:
            raise HTTPException(status_code=401, detail="Enter any non-empty demo token.")
    else:
        raise HTTPException(
            status_code=500,
            detail="Server misconfigured: STORE_API_TOKEN is not set in environment variables.",
        )
    return token


def check_rate_limit() -> None:
    now = time.time()
    while _request_timestamps and now - _request_timestamps[0] > 1.0:
        _request_timestamps.pop(0)
    if len(_request_timestamps) >= RATE_LIMIT_PER_SEC:
        raise HTTPException(status_code=429, detail="Rate limit exceeded (max 5 requests/sec).")
    _request_timestamps.append(now)


def build_checklist_payload(conn: sqlite3.Connection) -> Dict[str, Any]:
    rows = [
        dict(r)
        for r in conn.execute(
            "SELECT * FROM team_checklist ORDER BY member_code ASC, id ASC"
        ).fetchall()
    ]
    total = len(rows)
    completed = sum(1 for r in rows if r["completed"])
    percent = round((completed / total) * 100) if total else 0

    by_member: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        mc = r["member_code"]
        if mc not in by_member:
            by_member[mc] = {
                "member_code": mc,
                "member_name": r["member_name"],
                "role": r["role"],
                "completed": 0,
                "total": 0,
            }
        by_member[mc]["total"] += 1
        if r["completed"]:
            by_member[mc]["completed"] += 1

    return {
        "total": total,
        "completed": completed,
        "percent": percent,
        "by_member": list(by_member.values()),
        "tasks": rows,
    }


# ---------------------------------------------------------------------------
# Odoo 19 JSON-2 API Client (with Demo Mode fallback)
# ---------------------------------------------------------------------------
async def call_odoo(model: str, method: str, payload: Dict[str, Any], simulate_outage: bool = False) -> Any:
    global _demo_order_seq

    if simulate_outage:
        raise httpx.ConnectError("Simulated ERP outage (TC-05)")

    if DEMO_MODE:
        await asyncio.sleep(0.18)
        if model == "product.product" and method == "search_read":
            return _demo_products
        if model == "res.partner" and method == "search_read":
            return [{"id": 1, "name": "Walk-In Customer (Branch 00123)"}]
        if model == "sale.order" and method == "create":
            _demo_order_seq += 1
            oid = _demo_order_seq
            vals = payload.get("vals_list", [{}])[0] if "vals_list" in payload else payload.get("vals", {})
            _demo_orders[oid] = {"id": oid, "name": f"S{oid:05d}", "vals": vals, "state": "draft"}
            return [oid] if "vals_list" in payload else oid
        if model == "sale.order" and method == "write":
            ids = payload.get("ids", [])
            for oid in ids:
                if oid in _demo_orders:
                    _demo_orders[oid]["vals"].update(payload.get("vals", {}))
            return True
        if model == "sale.order" and method == "action_confirm":
            for oid in payload.get("ids", []):
                if oid in _demo_orders:
                    _demo_orders[oid]["state"] = "sale"
            return True
        if model == "sale.order" and method == "read":
            ids = payload.get("ids", [])
            return [{"id": oid, "name": _demo_orders.get(oid, {}).get("name", f"S{oid:05d}")} for oid in ids]
        return True

    url = f"{ODOO_URL}/json/2/{model}/{method}"
    headers = {
        "Authorization": f"bearer {ODOO_API_KEY}",
        "X-Odoo-Database": ODOO_DB,
        "Content-Type": "application/json",
    }
    async with httpx.AsyncClient(timeout=8.0) as client:
        resp = await client.post(url, headers=headers, json=payload)
        if resp.status_code >= 500:
            raise httpx.HTTPStatusError(f"Odoo {resp.status_code}", request=resp.request, response=resp)
        if resp.status_code >= 400:
            raise ValueError(f"Odoo API error ({resp.status_code}): {resp.text[:250]}")
        return resp.json()


async def call_odoo_with_retry(
    model: str,
    method: str,
    payload: Dict[str, Any],
    simulate_outage: bool = False,
) -> Any:
    delays = [0.4, 0.8, 1.2]
    last_err: Optional[Exception] = None
    for attempt in range(len(delays) + 1):
        try:
            return await call_odoo(model, method, payload, simulate_outage=simulate_outage)
        except (httpx.ConnectError, httpx.TimeoutException, httpx.HTTPStatusError) as exc:
            last_err = exc
            if attempt < len(delays):
                await asyncio.sleep(delays[attempt])
    raise ConnectionError(f"Odoo 19 unreachable after 3 retries: {last_err}")


# ---------------------------------------------------------------------------
# Pydantic Schemas
# ---------------------------------------------------------------------------
class SaleLineIn(BaseModel):
    item_name: Optional[str] = None
    qty: float = 1.0
    unit_price: float = 0.0
    tax_code: str = "VAT_INCL_12"


class SalePayloadIn(BaseModel):
    branch_code: Optional[str] = None
    or_no: Optional[str] = None
    txn_no: Optional[str] = None
    pos_datetime: Optional[str] = None
    cashier: str = "Cashier-01"
    tender_type: Optional[str] = "CASH"
    guest_count: int = 1
    senior_count: int = 0
    lines: Optional[List[SaleLineIn]] = None
    update_existing: bool = False
    simulate_outage: bool = False


class ExceptionMapIn(BaseModel):
    odoo_product_id: int


# ---------------------------------------------------------------------------
# Core Mapping & Sales Processing
# ---------------------------------------------------------------------------
def lookup_product(conn: sqlite3.Connection, raw_name: str) -> Optional[sqlite3.Row]:
    norm = normalize_name(raw_name)
    row = conn.execute(
        "SELECT odoo_product_id AS odoo_id, odoo_product_name AS name FROM cross_reference WHERE pos_name_norm = ?",
        (norm,),
    ).fetchone()
    if row:
        return row
    return conn.execute(
        "SELECT odoo_id, name FROM products WHERE normalized_name = ?",
        (norm,),
    ).fetchone()


def group_combo_lines(lines: List[SaleLineIn]) -> List[Dict[str, Any]]:
    """M-3 / FR-05: Group 0.00 component lines under their priced parent line."""
    grouped: List[Dict[str, Any]] = []
    current_parent: Optional[str] = None
    for line in lines:
        name = (line.item_name or "").strip()
        is_combo_child = line.unit_price == 0.0 and current_parent is not None
        if line.unit_price > 0:
            current_parent = name
        grouped.append(
            {
                "raw_name": name,
                "qty": line.qty,
                "unit_price": line.unit_price,
                "tax_code": line.tax_code,
                "combo_parent": current_parent if is_combo_child else None,
            }
        )
    return grouped


async def process_sale(payload: SalePayloadIn, from_dlq: bool = False) -> Dict[str, Any]:
    start = time.perf_counter()
    corr_id = f"CORR-{uuid.uuid4().hex[:8].upper()}"

    # 1. Strict Validation (TC-03) -> HTTP 400
    missing = []
    if not payload.branch_code:
        missing.append("branch_code")
    if not payload.or_no:
        missing.append("or_no")
    if not payload.txn_no:
        missing.append("txn_no")
    if not payload.pos_datetime:
        missing.append("pos_datetime")
    if not payload.lines or len(payload.lines) == 0:
        missing.append("lines")
    if missing:
        err = f"Validation failed: missing mandatory field(s): {', '.join(missing)}"
        elapsed = (time.perf_counter() - start) * 1000
        log_audit(corr_id, "VALIDATION_ERROR", 400, elapsed, err)
        raise HTTPException(status_code=400, detail=err)

    try:
        iso_dt = parse_pos_datetime(payload.pos_datetime)
    except ValueError as exc:
        elapsed = (time.perf_counter() - start) * 1000
        log_audit(corr_id, "VALIDATION_ERROR", 400, elapsed, str(exc))
        raise HTTPException(status_code=400, detail=str(exc))

    idem_key = f"{payload.branch_code.strip()}-{payload.or_no.strip()}"
    corr_id = idem_key
    conn = get_db()

    # 2. Idempotency Check (FR-05 / TC-04) & Update Path (TC-02)
    existing = conn.execute(
        "SELECT * FROM sales_ledger WHERE idempotency_key = ?", (idem_key,)
    ).fetchone()

    if existing and not payload.update_existing:
        elapsed = (time.perf_counter() - start) * 1000
        log_audit(
            corr_id,
            "DUPLICATE_IGNORED",
            200,
            elapsed,
            f"Duplicate prevented for key {idem_key} (Odoo Order {existing['odoo_order_name']})",
        )
        conn.close()
        return {
            "status": "duplicate",
            "idempotency_key": idem_key,
            "odoo_order_id": existing["odoo_order_id"],
            "odoo_order_name": existing["odoo_order_name"],
            "latency_ms": round(elapsed, 1),
            "message": "Duplicate transaction safely ignored (FR-05 Idempotency).",
        }

    # 3. Map Free-Text POS Lines + Combo Grouping
    grouped_lines = group_combo_lines(payload.lines)
    mapped_order_lines = []
    unmapped_items = []
    total_amount = 0.0

    for item in grouped_lines:
        match = lookup_product(conn, item["raw_name"])
        if not match:
            unmapped_items.append(item["raw_name"])
            conn.execute(
                """
                INSERT INTO exception_queue (idempotency_key, raw_item_name, normalized_name, status, created_at)
                VALUES (?, ?, ?, 'OPEN', ?)
                """,
                (idem_key, item["raw_name"], normalize_name(item["raw_name"]), now_ph_iso()),
            )
            continue

        desc = match["name"]
        if item["combo_parent"]:
            desc = f"{match['name']} [Combo Component of: {item['combo_parent']}]"

        mapped_order_lines.append(
            (
                0,
                0,
                {
                    "product_id": int(match["odoo_id"]),
                    "name": desc,
                    "product_uom_qty": float(item["qty"]),
                    "price_unit": float(item["unit_price"]),
                },
            )
        )
        total_amount += float(item["qty"]) * float(item["unit_price"])

    conn.commit()

    if not mapped_order_lines:
        elapsed = (time.perf_counter() - start) * 1000
        err = f"All items unmapped and routed to Exception Queue: {', '.join(unmapped_items)}"
        log_audit(corr_id, "EXCEPTION_QUEUED", 202, elapsed, err)
        conn.close()
        return {
            "status": "exception_queued",
            "idempotency_key": idem_key,
            "unmapped_items": unmapped_items,
            "latency_ms": round(elapsed, 1),
            "message": err,
        }

    # 4. Post or Update in Odoo 19
    try:
        partners = await call_odoo_with_retry(
            "res.partner",
            "search_read",
            {"domain": [], "fields": ["id", "name"], "limit": 1},
            simulate_outage=payload.simulate_outage,
        )
        partner_id = partners[0]["id"] if partners else 1

        note_text = (
            f"POS Branch: {payload.branch_code} | OR: {payload.or_no} | TXN: {payload.txn_no} | "
            f"Time: {iso_dt} | Tender: {payload.tender_type} | Cashier: {payload.cashier}"
        )

        if existing and payload.update_existing and existing["odoo_order_id"]:
            odoo_order_id = int(existing["odoo_order_id"])
            odoo_order_name = existing["odoo_order_name"] or f"SO-{odoo_order_id}"
            await call_odoo_with_retry(
                "sale.order",
                "write",
                {
                    "ids": [odoo_order_id],
                    "vals": {
                        "client_order_ref": idem_key,
                        "note": f"{note_text} [UPDATED]",
                    },
                },
                simulate_outage=payload.simulate_outage,
            )
            action_status = "updated"
        else:
            created = await call_odoo_with_retry(
                "sale.order",
                "create",
                {
                    "vals_list": [
                        {
                            "partner_id": partner_id,
                            "client_order_ref": idem_key,
                            "origin": f"POS-{payload.txn_no}",
                            "note": note_text,
                            "order_line": mapped_order_lines,
                        }
                    ]
                },
                simulate_outage=payload.simulate_outage,
            )
            odoo_order_id = created[0] if isinstance(created, list) else int(created)
            if AUTO_CONFIRM_ORDERS:
                await call_odoo_with_retry(
                    "sale.order",
                    "action_confirm",
                    {"ids": [odoo_order_id]},
                    simulate_outage=payload.simulate_outage,
                )
            read_res = await call_odoo_with_retry(
                "sale.order",
                "read",
                {"ids": [odoo_order_id], "fields": ["name"]},
                simulate_outage=payload.simulate_outage,
            )
            odoo_order_name = read_res[0]["name"] if read_res else f"S{odoo_order_id:05d}"
            action_status = "posted"

    except ConnectionError as exc:
        elapsed = (time.perf_counter() - start) * 1000
        err_msg = str(exc)
        if not from_dlq:
            clean_payload = payload.model_dump()
            clean_payload["simulate_outage"] = False
            conn.execute(
                """
                INSERT INTO dlq (idempotency_key, correlation_id, payload_json, error_detail, retry_count, status, created_at)
                VALUES (?, ?, ?, ?, 3, 'PENDING', ?)
                """,
                (idem_key, corr_id, json.dumps(clean_payload), err_msg, now_ph_iso()),
            )
            conn.commit()
        log_audit(corr_id, "DLQ_ROUTED", 503, elapsed, err_msg)
        conn.close()
        raise HTTPException(status_code=503, detail=f"Odoo 19 unavailable. Saved to Dead-Letter Queue. ({err_msg})")
    except Exception as exc:
        elapsed = (time.perf_counter() - start) * 1000
        log_audit(corr_id, "ERP_ERROR", 502, elapsed, str(exc))
        conn.close()
        raise HTTPException(status_code=502, detail=str(exc))

    elapsed = (time.perf_counter() - start) * 1000
    ts_now = now_ph_iso()

    if existing and payload.update_existing:
        conn.execute(
            """
            UPDATE sales_ledger
            SET tender_type = ?, total_amount = ?, status = 'UPDATED', latency_ms = ?, payload_json = ?, updated_at = ?
            WHERE idempotency_key = ?
            """,
            (
                payload.tender_type or "CASH",
                round(total_amount, 2),
                round(elapsed, 1),
                json.dumps(payload.model_dump()),
                ts_now,
                idem_key,
            ),
        )
    else:
        conn.execute(
            """
            INSERT OR REPLACE INTO sales_ledger
            (idempotency_key, branch_code, or_no, txn_no, pos_datetime_iso, tender_type, total_amount,
             odoo_order_id, odoo_order_name, status, latency_ms, payload_json, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'POSTED', ?, ?, ?, ?)
            """,
            (
                idem_key,
                payload.branch_code,
                payload.or_no,
                payload.txn_no,
                iso_dt,
                payload.tender_type or "CASH",
                round(total_amount, 2),
                odoo_order_id,
                odoo_order_name,
                round(elapsed, 1),
                json.dumps(payload.model_dump()),
                ts_now,
                ts_now,
            ),
        )
    conn.commit()
    conn.close()

    audit_status = "UPDATED" if action_status == "updated" else "POSTED"
    detail = f"Odoo Order {odoo_order_name} (ID {odoo_order_id}) | Total PHP {total_amount:.2f}"
    if unmapped_items:
        detail += f" | Unmapped queued: {', '.join(unmapped_items)}"
    log_audit(corr_id, audit_status, 200, elapsed, detail)

    return {
        "status": action_status,
        "idempotency_key": idem_key,
        "pos_datetime_iso": iso_dt,
        "odoo_order_id": odoo_order_id,
        "odoo_order_name": odoo_order_name,
        "total_amount": round(total_amount, 2),
        "unmapped_items": unmapped_items,
        "latency_ms": round(elapsed, 1),
        "demo_mode": DEMO_MODE,
    }


# ---------------------------------------------------------------------------
# API Routes
# ---------------------------------------------------------------------------
@app.get("/", include_in_schema=False)
async def serve_dashboard() -> FileResponse:
    return FileResponse(BASE_DIR / "dashboard.html")


@app.get("/api/health", tags=["System & Monitoring"])
async def health_check() -> Dict[str, Any]:
    """Check if the FastAPI Hub and Odoo 19 ERP are online."""
    odoo_ok = False
    if DEMO_MODE:
        odoo_ok = True
    else:
        try:
            async with httpx.AsyncClient(timeout=2.5) as client:
                r = await client.get(f"{ODOO_URL}/web/health")
                odoo_ok = r.status_code < 500
        except Exception:
            odoo_ok = False

    return {
        "hub_online": True,
        "odoo_online": odoo_ok,
        "demo_mode": DEMO_MODE,
        "odoo_url": ODOO_URL,
        "timestamp": now_ph_iso(),
    }


@app.post("/api/sync-products", tags=["Master Data (FR-02)"])
async def sync_products(_: str = Depends(verify_store_token)) -> Dict[str, Any]:
    """Pull sellable Product Master records from Odoo 19 into the Hub cross-reference database."""
    start = time.perf_counter()
    corr_id = f"SYNC-{uuid.uuid4().hex[:6].upper()}"
    try:
        items = await call_odoo_with_retry(
            "product.product",
            "search_read",
            {
                "domain": [["sale_ok", "=", True]],
                "fields": ["id", "name", "list_price", "default_code"],
                "limit": 200,
            },
        )
    except Exception as exc:
        elapsed = (time.perf_counter() - start) * 1000
        log_audit(corr_id, "SYNC_FAILED", 503, elapsed, str(exc), "Odoo-19-ERP", "Hub-Product-Master")
        raise HTTPException(status_code=503, detail=f"Failed to sync products from Odoo 19: {exc}")

    conn = get_db()
    ts = now_ph_iso()
    for p in items:
        pid = int(p["id"])
        name = str(p.get("name", ""))
        norm = normalize_name(name)
        price = float(p.get("list_price") or 0.0)
        code = str(p.get("default_code") or "")
        conn.execute(
            """
            INSERT OR REPLACE INTO products (odoo_id, name, normalized_name, list_price, default_code, synced_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (pid, name, norm, price, code, ts),
        )
        conn.execute(
            """
            INSERT OR REPLACE INTO cross_reference (pos_name_norm, pos_name_raw, odoo_product_id, odoo_product_name)
            VALUES (?, ?, ?, ?)
            """,
            (norm, name, pid, name),
        )
    conn.commit()
    conn.close()

    elapsed = (time.perf_counter() - start) * 1000
    log_audit(
        corr_id,
        "SYNCED",
        200,
        elapsed,
        f"Synced {len(items)} sellable products from Odoo 19",
        "Odoo-19-ERP",
        "Hub-Product-Master",
    )
    return {"status": "synced", "count": len(items), "latency_ms": round(elapsed, 1), "demo_mode": DEMO_MODE}


@app.post("/v1/sales", tags=["POS Sales Ingestion (INT-01)"])
async def ingest_sale(
    payload: SalePayloadIn,
    _: str = Depends(verify_store_token),
) -> Dict[str, Any]:
    """Receive a canonical POS sale, validate, map items, group combos, and post/update in Odoo 19."""
    check_rate_limit()
    return await process_sale(payload, from_dlq=False)


@app.post("/api/dlq/{dlq_id}/replay", tags=["Error Recovery (FR-04)"])
async def replay_dlq(dlq_id: int, _: str = Depends(verify_store_token)) -> Dict[str, Any]:
    """Replay a failed transaction stored in the Dead-Letter Queue once Odoo 19 is reachable."""
    conn = get_db()
    row = conn.execute("SELECT * FROM dlq WHERE id = ?", (dlq_id,)).fetchone()
    if not row:
        conn.close()
        raise HTTPException(status_code=404, detail="DLQ record not found.")

    raw_payload = json.loads(row["payload_json"])
    raw_payload["simulate_outage"] = False
    conn.close()

    result = await process_sale(SalePayloadIn(**raw_payload), from_dlq=True)

    conn = get_db()
    conn.execute("UPDATE dlq SET status = 'REPLAYED' WHERE id = ?", (dlq_id,))
    conn.commit()
    conn.close()
    return {"status": "replayed", "dlq_id": dlq_id, "result": result}


@app.post("/api/exceptions/{exc_id}/map", tags=["Error Recovery (FR-04)"])
async def map_exception(
    exc_id: int,
    body: ExceptionMapIn,
    _: str = Depends(verify_store_token),
) -> Dict[str, Any]:
    """Map an unmapped free-text POS item in the Exception Queue to a valid Odoo 19 Product ID."""
    conn = get_db()
    exc_row = conn.execute("SELECT * FROM exception_queue WHERE id = ?", (exc_id,)).fetchone()
    prod_row = conn.execute("SELECT * FROM products WHERE odoo_id = ?", (body.odoo_product_id,)).fetchone()
    if not exc_row or not prod_row:
        conn.close()
        raise HTTPException(status_code=404, detail="Exception record or target Odoo product not found.")

    conn.execute(
        """
        INSERT OR REPLACE INTO cross_reference (pos_name_norm, pos_name_raw, odoo_product_id, odoo_product_name)
        VALUES (?, ?, ?, ?)
        """,
        (exc_row["normalized_name"], exc_row["raw_item_name"], prod_row["odoo_id"], prod_row["name"]),
    )
    conn.execute("UPDATE exception_queue SET status = 'RESOLVED' WHERE id = ?", (exc_id,))
    conn.commit()
    conn.close()

    log_audit(
        f"MAP-{exc_id}",
        "MAPPED",
        200,
        0.0,
        f"Mapped '{exc_row['raw_item_name']}' -> Odoo Product '{prod_row['name']}' (ID {prod_row['odoo_id']})",
        "OpsHub-Admin",
        "Cross-Reference-DB",
    )
    return {"status": "resolved", "mapped_to": prod_row["name"]}


@app.get("/api/checklist", tags=["Team Task Hub (No Login)"])
async def get_team_checklist() -> Dict[str, Any]:
    """Fetch real-time shared team checklist progress for M1-M6 (no login required)."""
    conn = get_db()
    data = build_checklist_payload(conn)
    conn.close()
    return data


@app.post("/api/checklist/{task_id}/toggle", tags=["Team Task Hub (No Login)"])
async def toggle_checklist_task(task_id: str) -> Dict[str, Any]:
    """Toggle a checklist item's completion state in real time (no login required)."""
    conn = get_db()
    row = conn.execute("SELECT completed FROM team_checklist WHERE id = ?", (task_id,)).fetchone()
    if not row:
        conn.close()
        raise HTTPException(status_code=404, detail="Checklist task not found.")

    new_val = 0 if row["completed"] else 1
    ts = now_ph_iso() if new_val == 1 else ""
    conn.execute(
        "UPDATE team_checklist SET completed = ?, updated_at = ? WHERE id = ?",
        (new_val, ts, task_id),
    )
    conn.commit()
    data = build_checklist_payload(conn)
    conn.close()
    return data


@app.get("/api/dashboard-data", tags=["System & Monitoring"])
async def dashboard_data() -> Dict[str, Any]:
    """Return live KPIs, reconciliation summary, audit logs, queues, and team checklist summary."""
    conn = get_db()
    sales = [dict(r) for r in conn.execute("SELECT * FROM sales_ledger ORDER BY created_at DESC LIMIT 50").fetchall()]
    audits = [dict(r) for r in conn.execute("SELECT * FROM audit_log ORDER BY id DESC LIMIT 60").fetchall()]
    dlq_rows = [dict(r) for r in conn.execute("SELECT * FROM dlq ORDER BY id DESC LIMIT 30").fetchall()]
    exc_rows = [dict(r) for r in conn.execute("SELECT * FROM exception_queue ORDER BY id DESC LIMIT 30").fetchall()]
    prods = [dict(r) for r in conn.execute("SELECT * FROM products ORDER BY odoo_id ASC").fetchall()]
    checklist = build_checklist_payload(conn)
    conn.close()

    pos_total = round(sum(float(s["total_amount"]) for s in sales), 2)
    erp_total = round(sum(float(s["total_amount"]) for s in sales if s["odoo_order_id"]), 2)
    variance = round(pos_total - erp_total, 2)
    avg_latency = round(sum(float(s["latency_ms"]) for s in sales) / len(sales), 1) if sales else 0.0

    pending_dlq = sum(1 for d in dlq_rows if d["status"] == "PENDING")
    open_exc = sum(1 for e in exc_rows if e["status"] == "OPEN")

    return {
        "demo_mode": DEMO_MODE,
        "kpis": {
            "posted_sales": len(sales),
            "avg_latency_ms": avg_latency,
            "pending_dlq": pending_dlq,
            "open_exceptions": open_exc,
            "synced_products": len(prods),
        },
        "reconciliation": {
            "branch": "00123 - SM City Sucat",
            "pos_total": pos_total,
            "erp_total": erp_total,
            "variance": variance,
            "status": "MATCHED" if variance == 0.0 else "VARIANCE_FLAGGED",
        },
        "checklist": checklist,
        "sales": sales,
        "audit_log": audits,
        "dlq": dlq_rows,
        "exceptions": exc_rows,
        "products": prods,
    }


@app.post("/api/reset", tags=["System & Monitoring"])
async def reset_logs(_: str = Depends(verify_store_token)) -> Dict[str, Any]:
    """Clear sales ledger, audit logs, DLQ, and exception queue (keeps products & team checklist)."""
    conn = get_db()
    conn.executescript(
        """
        DELETE FROM sales_ledger;
        DELETE FROM audit_log;
        DELETE FROM dlq;
        DELETE FROM exception_queue;
        """
    )
    conn.commit()
    conn.close()
    return {"status": "reset", "message": "Sales ledger, audit logs, DLQ, and exception queue cleared."}