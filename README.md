# Angel's Pizza Philippines — Integration Hub (Micro Technologies POS → Odoo 19 ERP)

> **Course:** INTE 301 – Systems Integration and Architecture 1  
> **Institution:** Polytechnic University of the Philippines – Parañaque City Campus  
> **Instructor:** Prof. Francis Frederick A. Salao  
> **Team:** Team PIZZOLAR (Branch 00123 – SM City Sucat Prototype)

---

## 1. Executive Summary

**Angel's Pizza Philippines** operates over 157 outlets nationwide and is transitioning into a dedicated legal entity (*Angel's Pizza Inc.*). To eliminate disconnected branch spreadsheets and manual head-office consolidation without replacing BIR-accredited store POS terminals, this project implements a **Hub-and-Spoke Integration Middleware** built with **FastAPI (Python)** and **Odoo 19 Community (Docker)**.

The Integration Hub standardizes legacy **Micro Technologies POS** receipts into canonical JSON messages (`INT-01`), resolves free-text item names without SKUs, groups `PHP 0.00` combo component lines under priced parent items for accurate **Kit-BOM** ingredient depletion, enforces idempotency, and provides automated retry with Dead-Letter Queue (DLQ) recovery.

---

## 2. Key Features & Architecture

```text
[Micro Technologies POS] ──(HTTPS REST/JSON · INT-01)──▶ [FastAPI Integration Hub] ──(Odoo 19 JSON-2 API)──▶ [Odoo 19 ERP (Docker)]
                                                                   │
                                                                   ├── SQLite Ledger (Idempotency & Audit Trail)
                                                                   ├── Dead-Letter Queue (Outage Retry & Replay)
                                                                   ├── Exception Queue (Unmapped POS Item Resolution)
                                                                   └── OpsHub Web Dashboard + OpenAPI 3.1 (/docs)
```

### Core Capabilities
* **Product Master Sync (`FR-02`):** Pulls sellable SKUs from Odoo 19 into the Hub cross-reference table to maintain reference integrity.
* **Data Normalization & Combo Grouping (`FR-03` / `M-1` / `M-3` / `M-6`):** Normalizes free-text POS names, attaches `0.00` combo child lines under their priced parent, preserves VAT-inclusive totals, and converts local POS timestamps to ISO-8601 (`UTC+08:00`).
* **Kit-BOM Ingredient Depletion (`FR-07`):** Automatically explodes confirmed Odoo 19 Sales Orders into raw ingredients on Delivery Orders without double-counting combo revenue.
* **Idempotency & Safe Updates (`FR-05`):** Enforces composite keys (`{branch_code}-{or_no}`) to prevent duplicate ERP orders while supporting controlled updates (`TC-02`).
* **Resilience & Observability (`FR-04` / `NFR-03`):** Exponential retry on ERP outages, Dead-Letter Queue with 1-click replay, Exception Queue for unmapped items, and immutable structured audit logs.
* **Team Collaboration Hub:** Includes built-in **Team User Manual**, **Integration Hub Manual (`/docs`)**, **Visual Manual**, and a **Real-Time Shared Team Checklist (M1–M6)** with live progress tracking (no login required).
* **Dual-Mode Operation:** Runs live against local Docker **Odoo 19** (`DEMO_MODE=false`) or in interactive **Cloud Demo Mode** (`DEMO_MODE=true`) for 24/7 mobile previews on SnapDeploy.

---

## 3. Minimum Viable Integration Requirements (MVIR) Compliance

| Req ID | Category | Implementation in This Prototype |
| :--- | :--- | :--- |
| **FR-01** | Core Business Flow | End-to-end automated POS sale ingestion (`POST /v1/sales`) → confirmed Sales Order in Odoo 19. |
| **FR-02** | Master & Transactional Data | `POST /api/sync-products` syncs Odoo Product Master; Sales Orders reference synced Odoo Product IDs. |
| **FR-03** | Data Transformation | Free-text normalization, `0.00` combo grouping, and `UTC+08:00` ISO-8601 timestamp conversion. |
| **FR-04** | Error Handling & Retry | HTTP `400` validation rejections, 3-attempt backoff retry, Dead-Letter Queue (`HTTP 503`), and Exception Queue. |
| **FR-05** | Idempotency | Composite business key (`branch_code-or_no`) ignores duplicate submissions and keeps 1 ERP record. |
| **NFR-01** | Security & Auth | Bearer Token authentication (`Authorization: Bearer <token>`), externalized `.env` secrets, zero hardcoded credentials. |
| **NFR-02** | Latency & Throughput | Real-time transaction processing `< 5 seconds`, measured and logged per request in milliseconds. |
| **NFR-03** | Observability | Structured audit table capturing `Timestamp`, `Correlation_ID`, `Source_System`, `Target_System`, `Status`, and `Error_Detail`. |
| **NFR-04** | Maintainability | Externalized configuration via `.env`, modular FastAPI service, OpenAPI 3.1 (`/docs`), and Dockerized deployment. |

---

## 4. Verification Test Suite (`TC-01` to `TC-05`)

All 5 required test cases can be executed in one click from the **Test Suite (TC-01–05)** tab or via `/docs`:

| Test ID | Scenario | Expected Outcome |
| :--- | :--- | :--- |
| **TC-01** | Happy Path (Create) | Valid 1XL Pizza Slice combo posts to Odoo 19, confirms order, and triggers Kit-BOM ingredient depletion. |
| **TC-02** | Happy Path (Update) | Updates existing order metadata/tender in Odoo 19 without creating a duplicate record. |
| **TC-03** | Validation Failure | Payload missing mandatory fields (`or_no`, `lines`) is cleanly rejected with `HTTP 400`. |
| **TC-04** | Idempotency Check | Resubmitting the exact TC-01 receipt key returns `duplicate` and preserves a single ERP record. |
| **TC-05** | Connection Outage | Simulated ERP outage retries 3x, returns `HTTP 503`, queues to DLQ, and recovers via 1-click **Replay**. |

---

## 5. Quick Start

### Option A: Local Development (Live Odoo 19 Docker)
1. Start your **Odoo 19 + PostgreSQL** containers via Docker Desktop (`http://localhost:8069`).
2. Create a local `.env` file in the project root *(excluded from Git via `.gitignore`)*:
```env
STORE_API_TOKEN=your-branch-00123-secret-token
ODOO_URL=http://localhost:8069
ODOO_DB=angels_pizza
ODOO_API_KEY=your-odoo-19-api-key
AUTO_CONFIRM_ORDERS=true
DEMO_MODE=false
```
3. Install dependencies and start the FastAPI Hub:
```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
uvicorn hub_middleware:app --host 127.0.0.1 --port 8000 --reload
```
4. Open **`http://127.0.0.1:8000`** for the Operations Dashboard and **`http://127.0.0.1:8000/docs`** for OpenAPI 3.1 Swagger UI.

### Option B: Cloud Container Deployment (SnapDeploy Demo Mode)
1. Connect this repository to **SnapDeploy** (auto-detects `Dockerfile` and port `8000`).
2. Set the following **Environment Variables** in SnapDeploy:
   * `DEMO_MODE=true`
   * `STORE_API_TOKEN=<your-team-token>`
   * `AUTO_CONFIRM_ORDERS=true`
3. Deploy and share the generated `https://` URL for 24/7 mobile access to the dashboard, manuals, and real-time Team Checklist.

---

## 6. Project Team (Team PIZZOLAR)

| Code | Member | Role |
| :--- | :--- | :--- |
| **M1** | Tagomata, Denmark | Mapping & Data Lead |
| **M2** | Rabanillo, Ashley Rianne | Adapter Developer |
| **M3** | Mina, Chris Ivan | Hub Developer |
| **M4** | Soriano, Andrea Gail | Edge & Infra Lead |
| **M5** | Pamesa, Phoebe | Reconciliation & UAT Lead |
| **M6** | Duyugan, Aniewent Sharbel | Testing & Security Lead |