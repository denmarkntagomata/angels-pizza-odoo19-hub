# Angel's Pizza Integration Prototype — Setup & Testing Guide (Windows)

This guide walks you through starting Odoo 19, configuring the required master data, running the FastAPI Integration Hub, and executing **TC-01 through TC-05** for Section 6.1 of the Technical Design Document.

---

## Prerequisites (Install Once on Windows)
1. **Docker Desktop** (make sure it is open and running — green whale icon in the taskbar).
2. **Python 3.11+** (during installation, check **"Add Python to PATH"**).
3. All 5 project files saved inside `Desktop\angels-pizza-integration\`.

---

## PART A: Start Odoo 19 & Configure the ERP (Click-by-Click Checklist)

### Step 1: Start Docker Containers
Open **PowerShell** inside your `angels-pizza-integration` folder and run:
```powershell
docker compose up -d