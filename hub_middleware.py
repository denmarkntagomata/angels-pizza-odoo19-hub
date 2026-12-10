"""
PIZZOLAR OpsHub v2.0 — Angel's Pizza Inc. Integration Hub (INT-01 / INT-04)
Hub-and-Spoke middleware bridging legacy Micro Technologies POS to Odoo 19 JSON-2 API.
Aligned to INTE 301 Final Project MVIR (FR-01..FR-05, NFR-01..NFR-04) and Midterm Rules (M-1..M-7).
"""

import json
import os
import re
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, List, Optional

import httpx
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# 1. Externalized Configuration (NFR-01 & NFR-04 — Zero Hardcoded Secrets)
# ---------------------------------------------------------------------------
load_dotenv()

ODOO_URL = os.getenv("ODOO_URL", "http://localhost:8069").rstrip("/")
ODOO_DB = os.getenv("ODOO_DB", "angels_pizza_erp")
ODOO_API_KEY = os.getenv("ODOO_API_KEY", "").strip()
STORE_API_TOKEN = os.getenv("STORE_API_TOKEN", "").strip()
AUTO_CONFIRM_ORDERS = os.getenv("AUTO_CONFIRM_ORDERS", "true").lower() == "true"
DB_PATH = os.getenv("HUB_DB_PATH", "hub_ledger.db")

PH_TZ = timezone(timedelta(hours=8))

app = FastAPI(
    title="Angel's Pizza Integration Hub (INT-01 / INT-04)",
    version="2.0.0",
    description="Hub-and-Spoke middleware connecting Micro Technologies POS to Odoo 19 JSON-2 API.",
)


# ---------------------------------------------------------------------------
# 2. Token-Bucket Rate Limiter (NFR-02: 5 req/s ERP write cap, burst 20)
# ---------------------------------------------------------------------------
class TokenBucket:
    def __init__(self, rate: float = 5.0, capacity: float = 20.0):
        self.rate = rate
        self.capacity = capacity
        self.tokens = capacity
        self.last_refill = time.monotonic()
        self.lock = threading.Lock()

    def acquire(self) -> None:
        with self.lock:
            now = time.monotonic()
            elapsed = now - self.last_refill
            self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
            self.last_refill = now
            if self.tokens < 1.0:
                wait_time = (1.0 - self.tokens) / self.rate
                time.sleep(wait_time)
                self.tokens = 0.0
                self.last_refill = time.monotonic()
            else:
                self.tokens -= 1.0


erp_rate_limiter = TokenBucket(rate=5.0, capacity=20.0)


# ---------------------------------------------------------------------------
# 3. SQLite Durable Ledger, Audit Log, DLQ, Product XRef & Exception Queue
# ---------------------------------------------------------------------------
def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def now_ph_iso() -> str:
    return datetime.now(PH_TZ).isoformat(timespec="seconds")


def normalize_name(raw: str) -> str:
    """Rule M-1: Uppercase + single spaces, no guessing."""
    return re.sub(r"\s+", " ", raw.strip()).upper()


def init_db() -> None:
    conn = get_db()
    cur = conn.cursor()
    cur.executescript(
        """
        CREATE TABLE IF NOT EXISTS sales_ledger (
            idempotency_key TEXT PRIMARY KEY,
            branch_code TEXT NOT NULL,
            or_no TEXT NOT NULL,
            txn_no TEXT NOT NULL,
            business_date TEXT NOT NULL,
            total_sales TEXT NOT NULL,
            vatable_sales TEXT NOT NULL,
            vat_amount TEXT NOT NULL,
            vat_exempt_sales TEXT NOT NULL,
            zero_rated_sales TEXT NOT NULL,
            tender_summary TEXT NOT NULL,
            odoo_order_id INTEGER,
            odoo_state TEXT DEFAULT 'draft',
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS audit_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp_ph TEXT NOT NULL,
            correlation_id TEXT NOT NULL,
            source_system TEXT NOT NULL,
            target_system TEXT NOT NULL,
            status TEXT NOT NULL,
            latency_ms REAL DEFAULT 0,
            error_detail TEXT
        );

        CREATE TABLE IF NOT EXISTS dead_letter_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            idempotency_key TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            reason TEXT NOT NULL,
            replayed INTEGER DEFAULT 0,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS product_xref (
            normalized_name TEXT PRIMARY KEY,
            odoo_product_id INTEGER NOT NULL,
            odoo_name TEXT NOT NULL,
            list_price REAL NOT NULL,
            product_type TEXT DEFAULT 'consu',
            synced_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS exception_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            idempotency_key TEXT NOT NULL,
            branch_code TEXT NOT NULL,
            raw_item_name TEXT NOT NULL,
            normalized_name TEXT NOT NULL,
            qty TEXT NOT NULL,
            unit_price TEXT NOT NULL,
            status TEXT DEFAULT 'PENDING',
            resolved_odoo_product_id INTEGER,
            created_at TEXT NOT NULL
        );
        """
    )
    conn.commit()
    conn.close()


init_db()


def log_audit(
    correlation_id: str,
    source_system: str,
    target_system: str,
    status: str,
    error_detail: str = "",
    latency_ms: float = 0.0,
) -> None:
    conn = get_db()
    conn.execute(
        """
        INSERT INTO audit_log
            (timestamp_ph, correlation_id, source_system, target_system, status, latency_ms, error_detail)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (now_ph_iso(), correlation_id, source_system, target_system, status, round(latency_ms, 1), error_detail),
    )
    conn.commit()
    conn.close()


# ---------------------------------------------------------------------------
# 4. Pydantic Canonical Schemas (Appendix B — OpenAPI 3.1)
# ---------------------------------------------------------------------------
class SaleLine(BaseModel):
    line_no: int = Field(..., ge=1)
    item_name: str = Field(..., min_length=1)
    qty: str
    unit_price: str
    amount: str
    vat_flag: str = Field(..., pattern="^[VEZ]$")


class SaleTotals(BaseModel):
    total_sales: str
    vatable_sales: str
    vat_amount: str
    vat_exempt_sales: str = "0.00"
    zero_rated_sales: str = "0.00"


class SaleTender(BaseModel):
    type: str = Field(..., pattern="^(CASH|GCASH|CARD)$")
    amount: str


class SaleDiscount(BaseModel):
    type: str = Field(..., pattern="^(SC|PWD)$")
    amount: str


class Sale(BaseModel):
    idempotency_key: str
    or_no: str
    txn_no: str
    min: str
    pos_time_local: str
    business_date: str
    guests: int = 1
    senior_pwd_count: int = 0
    lines: List[SaleLine] = Field(..., min_length=1)
    totals: SaleTotals
    tenders: List[SaleTender] = Field(..., min_length=1)
    discount: Optional[SaleDiscount] = None


class SalesBatchRequest(BaseModel):
    branch_code: str = Field(..., min_length=5, max_length=5)
    sales: List[Sale] = Field(..., min_length=1, max_length=50)


class SaleUpdateRequest(BaseModel):
    branch_code: str = Field(..., min_length=5, max_length=5)
    guests: int = Field(..., ge=1)
    tender_type: str = Field(..., pattern="^(CASH|GCASH|CARD)$")
    correction_note: str = Field(..., min_length=3)


class ResolveExceptionRequest(BaseModel):
    odoo_product_id: int


# Return HTTP 400 (instead of FastAPI's default 422) for schema errors (TC-03 / Appendix B)
@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    err_summary = "; ".join([f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors()])
    log_audit("SCHEMA-ERROR", "Micro Technologies POS", "Integration Hub", "rejected_400", err_summary)
    return JSONResponse(
        status_code=400,
        content={
            "error": "Bad Request — Schema validation failed (TC-03)",
            "details": err_summary,
        },
    )


# ---------------------------------------------------------------------------
# 5. Authentication Dependency (NFR-01: Bearer Token from .env)
# ---------------------------------------------------------------------------
def verify_store_auth(authorization: Optional[str] = Header(default=None)) -> None:
    if not STORE_API_TOKEN:
        raise HTTPException(
            status_code=500,
            detail="Server misconfiguration: STORE_API_TOKEN is missing in .env (NFR-01).",
        )
    if not authorization or not authorization.startswith("Bearer "):
        log_audit("AUTH-FAIL", "Unknown Caller", "API Gateway", "rejected_401", "Missing Bearer token")
        raise HTTPException(status_code=401, detail="Unauthorized: Missing Bearer token.")
    token = authorization.split(" ", 1)[1].strip()
    if token != STORE_API_TOKEN:
        log_audit("AUTH-FAIL", "Unknown Caller", "API Gateway", "rejected_401", "Invalid store API token")
        raise HTTPException(status_code=401, detail="Unauthorized: Invalid or revoked store token.")


# ---------------------------------------------------------------------------
# 6. Odoo 19 JSON-2 API Client
# ---------------------------------------------------------------------------
class OdooTransientError(Exception):
    pass


def odoo_json2(model: str, method: str, payload: Dict[str, Any], timeout: float = 5.0) -> Any:
    if not ODOO_API_KEY:
        raise HTTPException(status_code=500, detail="ODOO_API_KEY is missing in .env.")
    erp_rate_limiter.acquire()
    url = f"{ODOO_URL}/json/2/{model}/{method}"
    headers = {
        "Authorization": f"Bearer {ODOO_API_KEY}",
        "X-Odoo-Database": ODOO_DB,
        "Content-Type": "application/json",
    }
    try:
        with httpx.Client(timeout=timeout) as client:
            resp = client.post(url, headers=headers, json=payload)
        if resp.status_code >= 500 or resp.status_code == 429:
            raise OdooTransientError(f"Odoo HTTP {resp.status_code}: {resp.text[:200]}")
        if resp.status_code >= 400:
            raise RuntimeError(f"Odoo JSON-2 error {resp.status_code}: {resp.text[:300]}")
        return resp.json()
    except (httpx.ConnectError, httpx.TimeoutException, httpx.NetworkError) as exc:
        raise OdooTransientError(f"Odoo unreachable: {exc}") from exc


def sync_products_from_odoo() -> List[Dict[str, Any]]:
    """FR-02 / FR-09: Pull Product Master from Odoo 19 into Hub Cross-Reference."""
    products = odoo_json2(
        "product.product",
        "search_read",
        {
            "domain": [["sale_ok", "=", True]],
            "fields": ["id", "name", "list_price", "type"],
            "limit": 200,
        },
    )
    conn = get_db()
    ts = now_ph_iso()
    for p in products:
        norm = normalize_name(p["name"])
        conn.execute(
            """
            INSERT INTO product_xref (normalized_name, odoo_product_id, odoo_name, list_price, product_type, synced_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(normalized_name) DO UPDATE SET
                odoo_product_id=excluded.odoo_product_id,
                odoo_name=excluded.odoo_name,
                list_price=excluded.list_price,
                product_type=excluded.product_type,
                synced_at=excluded.synced_at
            """,
            (norm, p["id"], p["name"], float(p.get("list_price", 0.0)), str(p.get("type", "consu")), ts),
        )
    conn.commit()
    conn.close()
    return products


def get_or_sync_product(raw_name: str) -> Optional[Dict[str, Any]]:
    """Rule M-1: Look up normalized free-text name in Hub XRef; sync once if table empty."""
    norm = normalize_name(raw_name)
    conn = get_db()
    row = conn.execute("SELECT * FROM product_xref WHERE normalized_name = ?", (norm,)).fetchone()
    if row:
        conn.close()
        return dict(row)

    # Try one live refresh from Odoo in case a new product was just created
    conn.close()
    try:
        sync_products_from_odoo()
    except Exception:
        return None

    conn = get_db()
    row = conn.execute("SELECT * FROM product_xref WHERE normalized_name = ?", (norm,)).fetchone()
    conn.close()
    return dict(row) if row else None


def get_sale_vat12_tax() -> Optional[Dict[str, Any]]:
    """Inspect Odoo's 12% sales VAT so Rule M-5 preserves POS VAT-inclusive totals to the centavo."""
    try:
        taxes = odoo_json2(
            "account.tax",
            "search_read",
            {
                "domain": [["type_tax_use", "=", "sale"], ["amount", "=", 12]],
                "fields": ["id", "name", "amount", "price_include"],
                "limit": 10,
            },
        )
        if not taxes:
            return None
        # Prefer tax-included if available, otherwise return first 12% sales tax
        for t in taxes:
            if t.get("price_include"):
                return t
        return taxes[0]
    except Exception:
        return None


def get_walkin_partner_id(branch_code: str) -> int:
    partner_name = f"Walk-In Customer (Branch {branch_code})"
    existing = odoo_json2(
        "res.partner",
        "search_read",
        {"domain": [["name", "=", partner_name]], "fields": ["id"], "limit": 1},
    )
    if existing:
        return int(existing[0]["id"])
    created = odoo_json2("res.partner", "create", {"vals_list": [{"name": partner_name}]})
    return int(created[0]) if isinstance(created, list) else int(created)


# ---------------------------------------------------------------------------
# 7. Transformation & Business Validation Engine (Rules M-1 to M-7)
# ---------------------------------------------------------------------------
def parse_decimal(val: str, field_name: str) -> Decimal:
    try:
        return Decimal(val).quantize(Decimal("0.01"))
    except (InvalidOperation, TypeError):
        raise ValueError(f"Invalid decimal value for {field_name}: {val}")


def normalize_pos_time(pos_time_local: str) -> str:
    """Rule M-6 / FR-02: Convert MM/DD/YYYY HH:MM:SS local time to ISO 8601 +08:00."""
    try:
        dt = datetime.strptime(pos_time_local.strip(), "%m/%d/%Y %H:%M:%S")
        return dt.replace(tzinfo=PH_TZ).isoformat()
    except ValueError:
        raise ValueError(f"Unparseable POS timestamp (expected MM/DD/YYYY HH:MM:SS): {pos_time_local}")


def validate_business_rules(branch_code: str, sale: Sale) -> Dict[str, Any]:
    """Appendix B: Enforce all 4 business validation rules without mutating printed totals."""
    expected_key = f"{branch_code}-{sale.or_no}"
    if sale.idempotency_key != expected_key:
        raise ValueError(f"Rule 4 violation: idempotency_key '{sale.idempotency_key}' must equal '{expected_key}'")

    iso_time = normalize_pos_time(sale.pos_time_local)
    total_sales = parse_decimal(sale.totals.total_sales, "totals.total_sales")
    vatable = parse_decimal(sale.totals.vatable_sales, "totals.vatable_sales")
    vat_amt = parse_decimal(sale.totals.vat_amount, "totals.vat_amount")
    exempt = parse_decimal(sale.totals.vat_exempt_sales, "totals.vat_exempt_sales")
    zero_rated = parse_decimal(sale.totals.zero_rated_sales, "totals.zero_rated_sales")

    # Rule 1: Line amounts sum to total_sales when no SC/PWD discount
    line_sum = sum((parse_decimal(l.amount, f"lines[{l.line_no}].amount") for l in sale.lines), Decimal("0.00"))
    if sale.senior_pwd_count == 0 and sale.discount is None and line_sum != total_sales:
        raise ValueError(f"Rule 1 violation: Line sum ({line_sum}) != total_sales ({total_sales})")

    # Rule 2: Tax buckets sum to total_sales
    tax_sum = vatable + vat_amt + exempt + zero_rated
    if tax_sum != total_sales:
        raise ValueError(f"Rule 2 violation: Tax components sum ({tax_sum}) != total_sales ({total_sales})")

    # Rule 3: Tender amounts sum to total_sales
    tender_sum = sum((parse_decimal(t.amount, "tenders.amount") for t in sale.tenders), Decimal("0.00"))
    if tender_sum != total_sales:
        raise ValueError(f"Rule 3 violation: Tender sum ({tender_sum}) != total_sales ({total_sales})")

    return {
        "iso_time": iso_time,
        "total_sales": total_sales,
        "vatable": vatable,
        "vat_amt": vat_amt,
        "exempt": exempt,
        "zero_rated": zero_rated,
    }


def group_combo_lines(lines: List[SaleLine]) -> List[Dict[str, Any]]:
    """Rule M-3 / FR-05: Attach every 0.00 child line under its preceding priced parent."""
    grouped: List[Dict[str, Any]] = []
    current_parent: Optional[str] = None
    for line in lines:
        amt = parse_decimal(line.amount, "line.amount")
        unit = parse_decimal(line.unit_price, "line.unit_price")
        qty = parse_decimal(line.qty, "line.qty")
        is_child = unit == Decimal("0.00") and amt == Decimal("0.00") and current_parent is not None
        if not is_child:
            current_parent = line.item_name.strip()
        grouped.append(
            {
                "line_no": line.line_no,
                "raw_name": line.item_name,
                "qty": float(qty),
                "unit_price": unit,
                "amount": amt,
                "vat_flag": line.vat_flag,
                "is_combo_child": is_child,
                "parent_name": current_parent if is_child else None,
            }
        )
    return grouped


def post_sale_to_odoo_with_retry(branch_code: str, sale: Sale, validated: Dict[str, Any]) -> Dict[str, Any]:
    """Delivers one validated sale to Odoo 19 with M-1..M-7 mapping, retries, and DLQ fallback."""
    key = sale.idempotency_key
    grouped_lines = group_combo_lines(sale.lines)

    # Map items via XRef (Rule M-1); send unmapped items to Exception Queue (FR-04) without blocking valid lines
    mapped_order_lines = []
    unmapped_items = []
    vat12_tax = get_sale_vat12_tax()

    for item in grouped_lines:
        xref = get_or_sync_product(item["raw_name"])
        if not xref:
            unmapped_items.append(item)
            conn = get_db()
            conn.execute(
                """
                INSERT INTO exception_queue
                    (idempotency_key, branch_code, raw_item_name, normalized_name, qty, unit_price, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?, 'PENDING', ?)
                """,
                (
                    key,
                    branch_code,
                    item["raw_name"],
                    normalize_name(item["raw_name"]),
                    f"{item['qty']:.2f}",
                    f"{item['unit_price']:.2f}",
                    now_ph_iso(),
                ),
            )
            conn.commit()
            conn.close()
            log_audit(
                key,
                "Transformation Engine",
                "Exception Queue",
                "exception_unmapped",
                f"Unmapped POS item '{item['raw_name']}' queued for supply-chain mapping (FR-04).",
            )
            continue

        # Rule M-5: Preserve VAT-inclusive POS total to the centavo
        unit_price_float = float(item["unit_price"])
        tax_ids_cmd: List[Any] = [[6, 0, []]]
        if item["vat_flag"] == "V" and unit_price_float > 0 and vat12_tax:
            tax_ids_cmd = [[6, 0, [vat12_tax["id"]]]]
            if not vat12_tax.get("price_include", False):
                # Convert VAT-inclusive POS price to tax-exclusive unit price so Odoo recomputes exact POS total
                unit_price_float = round(unit_price_float / 1.12, 4)

        desc = xref["odoo_name"]
        if item["is_combo_child"]:
            desc = f"[Combo Component of {item['parent_name']}] {xref['odoo_name']}"

        mapped_order_lines.append(
            [
                0,
                0,
                {
                    "product_id": xref["odoo_product_id"],
                    "name": desc,
                    "product_uom_qty": item["qty"],
                    "price_unit": unit_price_float,
                    "tax_ids": tax_ids_cmd,
                },
            ]
        )

    if not mapped_order_lines:
        return {
            "idempotency_key": key,
            "status": "exception_queued",
            "unmapped_items": [u["raw_name"] for u in unmapped_items],
            "message": "All items were unmapped and routed to Exception Queue (FR-04).",
        }

    tender_str = ", ".join([f"{t.type}: PHP {t.amount}" for t in sale.tenders])
    order_note = (
        f"BIR OR#: {sale.or_no} | TXN#: {sale.txn_no} | MIN: {sale.min}\n"
        f"POS Time (PH +08:00): {validated['iso_time']} | Guests: {sale.guests}\n"
        f"POS Totals — Gross: PHP {validated['total_sales']} | Vatable: PHP {validated['vatable']} | "
        f"VAT 12%: PHP {validated['vat_amt']} | Exempt: PHP {validated['exempt']}\n"
        f"Tenders: {tender_str}"
    )

    # Retry with exponential backoff (1s, 2s, 4s) on transient failures (Section 5.2 / FR-04)
    backoff_delays = [1, 2, 4]
    last_err = ""
    for attempt in range(1, len(backoff_delays) + 1):
        try:
            # Idempotency guard in Odoo itself (check client_order_ref before creating)
            existing = odoo_json2(
                "sale.order",
                "search_read",
                {"domain": [["client_order_ref", "=", key]], "fields": ["id", "state"], "limit": 1},
            )
            if existing:
                order_id = int(existing[0]["id"])
                order_state = str(existing[0].get("state", "draft"))
            else:
                partner_id = get_walkin_partner_id(branch_code)
                created = odoo_json2(
                    "sale.order",
                    "create",
                    {
                        "vals_list": [
                            {
                                "partner_id": partner_id,
                                "client_order_ref": key,
                                "origin": f"POS-{branch_code}-{sale.txn_no}",
                                "note": order_note,
                                "order_line": mapped_order_lines,
                            }
                        ]
                    },
                )
                order_id = int(created[0]) if isinstance(created, list) else int(created)
                order_state = "draft"

                # Auto-confirm Sales Order to trigger BOM / Inventory depletion (FR-07)
                if AUTO_CONFIRM_ORDERS:
                    try:
                        odoo_json2("sale.order", "action_confirm", {"ids": [order_id]})
                        order_state = "sale"
                    except Exception as confirm_err:
                        log_audit(
                            key,
                            "ERP Connector",
                            "Odoo 19",
                            "confirm_skipped",
                            f"Order created (ID {order_id}) as draft; confirm note: {confirm_err}",
                        )

            conn = get_db()
            conn.execute(
                """
                INSERT OR REPLACE INTO sales_ledger
                    (idempotency_key, branch_code, or_no, txn_no, business_date,
                     total_sales, vatable_sales, vat_amount, vat_exempt_sales, zero_rated_sales,
                     tender_summary, odoo_order_id, odoo_state, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    key,
                    branch_code,
                    sale.or_no,
                    sale.txn_no,
                    sale.business_date,
                    str(validated["total_sales"]),
                    str(validated["vatable"]),
                    str(validated["vat_amt"]),
                    str(validated["exempt"]),
                    str(validated["zero_rated"]),
                    tender_str,
                    order_id,
                    order_state,
                    now_ph_iso(),
                ),
            )
            conn.commit()
            conn.close()

            return {
                "idempotency_key": key,
                "status": "accepted_with_exceptions" if unmapped_items else "accepted",
                "odoo_order_id": order_id,
                "odoo_state": order_state,
                "unmapped_items": [u["raw_name"] for u in unmapped_items],
            }
        except OdooTransientError as exc:
            last_err = str(exc)
            log_audit(key, "ERP Connector", "Odoo 19", f"retry_{attempt}", last_err)
            if attempt < len(backoff_delays):
                time.sleep(backoff_delays[attempt - 1])

    # Retries exhausted -> Dead-Letter Queue (FR-04 / TC-05)
    conn = get_db()
    conn.execute(
        """
        INSERT INTO dead_letter_queue (idempotency_key, payload_json, reason, replayed, created_at)
        VALUES (?, ?, ?, 0, ?)
        """,
        (key, json.dumps({"branch_code": branch_code, "sale": sale.model_dump()}), last_err, now_ph_iso()),
    )
    conn.commit()
    conn.close()
    log_audit(key, "ERP Connector", "Dead-Letter Queue", "dead_lettered", last_err)
    return {"idempotency_key": key, "status": "dead_lettered", "reason": last_err}


# ---------------------------------------------------------------------------
# 8. API Endpoints
# ---------------------------------------------------------------------------
@app.get("/", include_in_schema=False)
def serve_dashboard():
    return FileResponse("dashboard.html")


@app.get("/health")
def health_check():
    """Checks both Integration Hub and live Odoo 19 ERP connectivity."""
    t0 = time.perf_counter()
    odoo_online = False
    odoo_msg = "Connected"
    try:
        odoo_json2("res.company", "search_read", {"domain": [], "fields": ["id", "name"], "limit": 1}, timeout=2.0)
        odoo_online = True
    except Exception as exc:
        odoo_msg = str(exc)[:140]
    latency_ms = round((time.perf_counter() - t0) * 1000, 1)
    return {
        "hub_status": "online",
        "odoo_status": "online" if odoo_online else "offline",
        "odoo_db": ODOO_DB,
        "odoo_detail": odoo_msg,
        "auth_configured": bool(STORE_API_TOKEN and ODOO_API_KEY),
        "health_latency_ms": latency_ms,
        "timestamp_ph": now_ph_iso(),
    }


@app.post("/v1/master/sync", dependencies=[Depends(verify_store_auth)])
def sync_master_data():
    """FR-02 / FR-09: Synchronize Product Master from Odoo 19 into Hub Cross-Reference."""
    t0 = time.perf_counter()
    try:
        products = sync_products_from_odoo()
        latency_ms = round((time.perf_counter() - t0) * 1000, 1)
        log_audit(
            "MASTER-SYNC",
            "Odoo 19 ERP",
            "Integration Hub",
            "master_synced",
            f"Synced {len(products)} saleable products into Hub cross-reference.",
            latency_ms,
        )
        return {
            "status": "synced",
            "count": len(products),
            "latency_ms": latency_ms,
            "products": products,
        }
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Odoo 19 unreachable for master sync: {exc}")


@app.get("/v1/master/products")
def list_master_products():
    conn = get_db()
    rows = conn.execute("SELECT * FROM product_xref ORDER BY odoo_product_id ASC").fetchall()
    conn.close()
    return {"products": [dict(r) for r in rows]}


@app.post("/v1/sales", status_code=202, dependencies=[Depends(verify_store_auth)])
def ingest_sales_batch(batch: SalesBatchRequest):
    """INT-01: Ingest 1..50 POS sales with validation, idempotency (M-7), and Odoo 19 posting."""
    t0 = time.perf_counter()
    results = []
    has_dlq = False

    for sale in batch.sales:
        key = sale.idempotency_key
        # Idempotency check in local ledger (TC-04 / FR-05)
        conn = get_db()
        existing = conn.execute(
            "SELECT odoo_order_id, odoo_state FROM sales_ledger WHERE idempotency_key = ?", (key,)
        ).fetchone()
        conn.close()
        if existing:
            latency_ms = round((time.perf_counter() - t0) * 1000, 1)
            log_audit(
                key,
                "Micro Technologies POS",
                "Integration Hub",
                "duplicate",
                f"Blocked duplicate sale; already posted to Odoo Order ID {existing['odoo_order_id']}.",
                latency_ms,
            )
            results.append(
                {
                    "idempotency_key": key,
                    "status": "duplicate",
                    "odoo_order_id": existing["odoo_order_id"],
                }
            )
            continue

        # Business Rules Validation (Appendix B)
        try:
            validated = validate_business_rules(batch.branch_code, sale)
        except ValueError as err:
            log_audit(key, "Micro Technologies POS", "API Gateway", "rejected_400", str(err))
            return JSONResponse(
                status_code=400,
                content={"error": "Business rule validation failed", "idempotency_key": key, "details": str(err)},
            )

        # Deliver to Odoo 19
        outcome = post_sale_to_odoo_with_retry(batch.branch_code, sale, validated)
        latency_ms = round((time.perf_counter() - t0) * 1000, 1)
        if outcome["status"] == "dead_lettered":
            has_dlq = True
        elif outcome["status"].startswith("accepted"):
            log_audit(
                key,
                "Micro Technologies POS",
                "Odoo 19",
                f"posted_odoo_{outcome['odoo_state']}",
                f"Odoo Order ID {outcome['odoo_order_id']} | Gross PHP {validated['total_sales']}",
                latency_ms,
            )
        results.append(outcome)

    total_ms = round((time.perf_counter() - t0) * 1000, 1)
    status_code = 503 if has_dlq else 202
    return JSONResponse(
        status_code=status_code,
        content={
            "branch_code": batch.branch_code,
            "latency_ms": total_ms,
            "latency_sec": round(total_ms / 1000, 3),
            "nfr02_pass": total_ms < 5000,
            "results": results,
        },
    )


@app.put("/v1/sales/{idempotency_key}", dependencies=[Depends(verify_store_auth)])
def update_existing_sale(idempotency_key: str, req: SaleUpdateRequest):
    """TC-02: Update an existing Odoo 19 sale record in-place without duplicating."""
    t0 = time.perf_counter()
    conn = get_db()
    row = conn.execute(
        "SELECT odoo_order_id FROM sales_ledger WHERE idempotency_key = ?", (idempotency_key,)
    ).fetchone()
    conn.close()
    if not row:
        raise HTTPException(status_code=404, detail=f"Sale '{idempotency_key}' not found. Run TC-01 first.")

    order_id = int(row["odoo_order_id"])
    updated_note = (
        f"[UPDATED {now_ph_iso()}] Branch {req.branch_code} | Guests: {req.guests} | "
        f"Tender: {req.tender_type} | Note: {req.correction_note}"
    )
    try:
        odoo_json2("sale.order", "write", {"ids": [order_id], "vals": {"note": updated_note}})
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Failed to update Odoo Order {order_id}: {exc}")

    latency_ms = round((time.perf_counter() - t0) * 1000, 1)
    log_audit(
        idempotency_key,
        "Micro Technologies POS",
        "Odoo 19",
        "updated_odoo",
        f"Updated Odoo Order ID {order_id}: guests={req.guests}, note='{req.correction_note}'",
        latency_ms,
    )
    return {
        "status": "updated",
        "idempotency_key": idempotency_key,
        "odoo_order_id": order_id,
        "latency_ms": latency_ms,
        "latency_sec": round(latency_ms / 1000, 3),
    }


@app.post("/v1/dlq/replay", dependencies=[Depends(verify_store_auth)])
def replay_dlq():
    """TC-05 / FR-04: Replay pending Dead-Letter Queue messages once Odoo 19 recovers."""
    t0 = time.perf_counter()
    conn = get_db()
    pending = conn.execute("SELECT * FROM dead_letter_queue WHERE replayed = 0 ORDER BY id ASC").fetchall()
    conn.close()

    replayed_results = []
    for row in pending:
        data = json.loads(row["payload_json"])
        sale = Sale(**data["sale"])
        branch_code = data["branch_code"]
        validated = validate_business_rules(branch_code, sale)
        outcome = post_sale_to_odoo_with_retry(branch_code, sale, validated)
        if outcome["status"].startswith("accepted"):
            conn = get_db()
            conn.execute("UPDATE dead_letter_queue SET replayed = 1 WHERE id = ?", (row["id"],))
            conn.commit()
            conn.close()
            log_audit(
                sale.idempotency_key,
                "Dead-Letter Queue",
                "Odoo 19",
                "replayed_odoo",
                f"Recovered from DLQ #{row['id']} -> Odoo Order ID {outcome['odoo_order_id']}",
                round((time.perf_counter() - t0) * 1000, 1),
            )
            replayed_results.append(outcome)

    latency_ms = round((time.perf_counter() - t0) * 1000, 1)
    return {
        "replayed_count": len(replayed_results),
        "latency_ms": latency_ms,
        "results": replayed_results,
    }


@app.get("/v1/exceptions")
def view_exceptions():
    conn = get_db()
    rows = conn.execute("SELECT * FROM exception_queue ORDER BY id DESC LIMIT 100").fetchall()
    conn.close()
    return {"exceptions": [dict(r) for r in rows]}


@app.post("/v1/exceptions/{exc_id}/resolve", dependencies=[Depends(verify_store_auth)])
def resolve_exception(exc_id: int, req: ResolveExceptionRequest):
    """FR-04 / R-10: Link an unmapped POS item name to an Odoo product once for all future sales."""
    conn = get_db()
    exc_row = conn.execute("SELECT * FROM exception_queue WHERE id = ?", (exc_id,)).fetchone()
    if not exc_row:
        conn.close()
        raise HTTPException(status_code=404, detail="Exception record not found.")

    prod = conn.execute(
        "SELECT * FROM product_xref WHERE odoo_product_id = ? LIMIT 1", (req.odoo_product_id,)
    ).fetchone()
    if not prod:
        conn.close()
        raise HTTPException(status_code=404, detail="Target Odoo product not found. Run Master Sync first.")

    # Save alias in product_xref so all future sales with this POS text map automatically
    conn.execute(
        """
        INSERT OR REPLACE INTO product_xref
            (normalized_name, odoo_product_id, odoo_name, list_price, product_type, synced_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            exc_row["normalized_name"],
            prod["odoo_product_id"],
            prod["odoo_name"],
            prod["list_price"],
            prod["product_type"],
            now_ph_iso(),
        ),
    )
    conn.execute(
        "UPDATE exception_queue SET status = 'RESOLVED', resolved_odoo_product_id = ? WHERE normalized_name = ?",
        (prod["odoo_product_id"], exc_row["normalized_name"]),
    )
    conn.commit()
    conn.close()

    log_audit(
        exc_row["idempotency_key"],
        "Supply Chain Owner",
        "Hub Cross-Reference",
        "exception_resolved",
        f"Mapped '{exc_row['raw_item_name']}' -> Odoo Product #{prod['odoo_product_id']} ({prod['odoo_name']})",
    )
    return {"status": "resolved", "mapped_name": exc_row["raw_item_name"], "odoo_product": prod["odoo_name"]}


@app.get("/v1/reconciliation")
def daily_reconciliation(branch_code: str = "00123"):
    """FR-12 / IG-6: Compare POS Ledger totals vs. live Odoo 19 Sales Orders using Decimal arithmetic."""
    conn = get_db()
    rows = conn.execute("SELECT * FROM sales_ledger WHERE branch_code = ?", (branch_code,)).fetchall()
    conn.close()

    pos_count = len(rows)
    pos_gross = sum((Decimal(r["total_sales"]) for r in rows), Decimal("0.00"))
    pos_vatable = sum((Decimal(r["vatable_sales"]) for r in rows), Decimal("0.00"))
    pos_vat = sum((Decimal(r["vat_amount"]) for r in rows), Decimal("0.00"))
    ledger_keys = {r["idempotency_key"] for r in rows}

    odoo_online = True
    odoo_count = 0
    odoo_gross = Decimal("0.00")
    odoo_untaxed = Decimal("0.00")
    odoo_tax = Decimal("0.00")
    missing_in_odoo: List[str] = []

    try:
        odoo_orders = odoo_json2(
            "sale.order",
            "search_read",
            {
                "domain": [["client_order_ref", "in", list(ledger_keys)]] if ledger_keys else [["id", "=", -1]],
                "fields": ["id", "name", "client_order_ref", "amount_total", "amount_untaxed", "amount_tax", "state"],
                "limit": 200,
            },
            timeout=3.0,
        )
        odoo_keys = {o.get("client_order_ref") for o in odoo_orders}
        missing_in_odoo = sorted(list(ledger_keys - odoo_keys))
        odoo_count = len(odoo_orders)
        odoo_gross = sum((Decimal(str(o["amount_total"])).quantize(Decimal("0.01")) for o in odoo_orders), Decimal("0.00"))
        odoo_untaxed = sum((Decimal(str(o["amount_untaxed"])).quantize(Decimal("0.01")) for o in odoo_orders), Decimal("0.00"))
        odoo_tax = sum((Decimal(str(o["amount_tax"])).quantize(Decimal("0.01")) for o in odoo_orders), Decimal("0.00"))
    except Exception:
        odoo_online = False

    variance_gross = (pos_gross - odoo_gross).quantize(Decimal("0.01"))
    variance_count = pos_count - odoo_count
    status = "OFFLINE" if not odoo_online else ("MATCHED" if variance_gross == Decimal("0.00") and variance_count == 0 else "OPEN_VARIANCE")

    return {
        "branch_code": branch_code,
        "checked_at_ph": now_ph_iso(),
        "odoo_online": odoo_online,
        "status": status,
        "pos_ledger": {
            "count": pos_count,
            "gross": f"{pos_gross:.2f}",
            "vatable": f"{pos_vatable:.2f}",
            "vat": f"{pos_vat:.2f}",
        },
        "odoo_erp": {
            "count": odoo_count,
            "gross": f"{odoo_gross:.2f}",
            "untaxed": f"{odoo_untaxed:.2f}",
            "tax": f"{odoo_tax:.2f}",
        },
        "variance": {
            "count": variance_count,
            "gross": f"{variance_gross:.2f}",
            "missing_keys": missing_in_odoo,
        },
    }


@app.get("/v1/audit")
def view_audit_log():
    conn = get_db()
    rows = conn.execute("SELECT * FROM audit_log ORDER BY id DESC LIMIT 100").fetchall()
    conn.close()
    return {"audit_log": [dict(r) for r in rows]}


@app.get("/v1/dlq")
def view_dlq():
    conn = get_db()
    rows = conn.execute("SELECT * FROM dead_letter_queue ORDER BY id DESC LIMIT 100").fetchall()
    conn.close()
    return {"dead_letter_queue": [dict(r) for r in rows]}


@app.post("/v1/admin/reset", dependencies=[Depends(verify_store_auth)])
def reset_demo_tables():
    """Clears local Hub test logs (keeps Odoo Master XRef) for a clean Finals demo run."""
    conn = get_db()
    conn.executescript(
        """
        DELETE FROM sales_ledger;
        DELETE FROM audit_log;
        DELETE FROM dead_letter_queue;
        DELETE FROM exception_queue;
        """
    )
    conn.commit()
    conn.close()
    return {"status": "reset_complete", "timestamp_ph": now_ph_iso()}