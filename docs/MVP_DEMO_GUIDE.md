# CloudCost AI — End-to-End MVP Demo Guide

This guide walks through a complete, reproducible backend demonstration of CloudCost AI from user registration and AWS CSV ingestion through analytics, anomaly detection, resource utilization analysis, optimization recommendation persistence, human approval/rejection, safe deterministic simulation, and immutable audit history.

> [!IMPORTANT]
> CloudCost AI runs in **simulation-only mode** (`execution_mode = "simulation"`). It never modifies live cloud resources or calls AWS, Azure, or GCP APIs.

---

## 1. Prerequisites & Environment Setup

- **Python:** 3.13+ with dependencies from `requirements.txt` installed in `.venv`
- **PostgreSQL:** Running instance (default `localhost:5432`, database `cloudcost_ai`, user `cloudcost_app`)
- **Environment file (`.env`):** Copy `.env.example` to `.env` and fill in your PostgreSQL password and JWT secret:

```ini
DB_HOST=localhost
DB_PORT=5432
DB_NAME=cloudcost_ai
DB_USER=cloudcost_app
DB_PASSWORD=<YOUR_ACTUAL_POSTGRESQL_PASSWORD>
JWT_SECRET_KEY=<AT_LEAST_32_BYTE_RANDOM_SECRET>
JWT_ALGORITHM=HS256
JWT_ACCESS_TOKEN_EXPIRE_MINUTES=60
```

If creating a fresh virtual environment:

```powershell
python -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
```

---

## 2. Start PostgreSQL, Apply Migrations, and Launch FastAPI

1. Ensure PostgreSQL is running (on Windows, verify the `postgresql` service is started and accepting connections on `localhost:5432`).
2. Apply Alembic migrations and verify zero schema drift:

```powershell
.venv\Scripts\alembic.exe upgrade head
.venv\Scripts\alembic.exe check
```

3. Start the FastAPI server:

```powershell
.venv\Scripts\uvicorn.exe app.main:app --reload --host 127.0.0.1 --port 8000
```

4. Verify service and database health (`GET /health` and `GET /health/db`) or open Swagger UI at `http://127.0.0.1:8000/docs`:

```powershell
curl.exe -s http://127.0.0.1:8000/health/db
```

Expected: `{"status":"connected","database":"cloudcost_ai"}`.

---

## 3. Sample CSV Files & Format

Two validated AWS sample files are provided in `docs/samples/`:

1. **`docs/samples/demo_aws_billing.csv`** (11 rows, AWS CUR schema)
   - Required canonical columns mapped from AWS headers:
     - `lineItem/ProductCode` -> `provider_service`
     - `bill/BillingPeriodStartDate` -> `billing_period_start`
     - `bill/BillingPeriodEndDate` -> `billing_period_end`
     - `lineItem/UnblendedCost` -> `cost_amount`
     - `lineItem/CurrencyCode` -> `currency` (`USD`)
   - Additional supported AWS headers included: `identity/LineItemId`, `lineItem/UsageStartDate`, `lineItem/UsageEndDate`, `lineItem/UsageType`, `lineItem/UsageAmount`, `pricing/unit`, `pricing/term`, `product/region`, `lineItem/ResourceId`, `lineItem/LineItemType`, `product/instanceType`.
   - Contains 10 daily rows (`2026-11-08` to `2026-11-17`) for `i-0demo111idle0001` (`$19.00–$21.00/day` baseline, spiking to `$180.00` on `2026-11-17`) and 1 row (`$120.00` on `2026-11-17`) for `i-0demo222under002`.

2. **`docs/samples/demo_aws_utilization.csv`** (15 rows, AWS CloudWatch schema)
   - Required canonical columns mapped from AWS headers:
     - `InstanceId` -> `provider_resource_id`
     - `MetricName` -> `metric_name` (`CPUUtilization` -> `cpu_utilization`)
     - `Average` -> `metric_value`
     - `Unit` -> `unit` (`Percent` -> `percent`)
     - `Timestamp` -> `measured_at`
   - Additional supported AWS headers included: `Namespace`, `Period`, `Statistic`.
   - Contains 8 fresh daily samples (`0.40%–0.90%` CPU) for `i-0demo111idle0001` (`idle`) and 7 daily samples (`11.00%–15.00%` CPU) for `i-0demo222under002` (`underutilized`).

---

## 4. End-to-End API Demo Sequence (PowerShell)

Run the following sequence against `http://127.0.0.1:8000` (with `$BASE = "http://127.0.0.1:8000"`).

### Step 1 — Register and Authenticate

```powershell
$BASE = "http://127.0.0.1:8000"

Invoke-RestMethod -Method Post -Uri "$BASE/auth/register" -ContentType "application/json" -Body '{
  "email": "demo-owner@acme-cloud.io",
  "full_name": "Demo Cloud Owner",
  "password": "DemoPassword!2026"
}'

$login = Invoke-RestMethod -Method Post -Uri "$BASE/auth/login" -ContentType "application/json" -Body '{
  "email": "demo-owner@acme-cloud.io",
  "password": "DemoPassword!2026"
}'
$headers = @{ Authorization = "Bearer $($login.access_token)" }
```

- **Expected:** `201 Created` on `/auth/register`, `200 OK` on `/auth/login` returning a Bearer JWT.

### Step 2 — Create Organization, Cloud Account, and Business Project

```powershell
$org = Invoke-RestMethod -Method Post -Uri "$BASE/organizations" -Headers $headers -ContentType "application/json" -Body '{
  "name": "Acme Demo Workspace",
  "slug": "acme-demo-workspace"
}'
$orgId = $org.id

$account = Invoke-RestMethod -Method Post -Uri "$BASE/organizations/$orgId/cloud-accounts" -Headers $headers -ContentType "application/json" -Body '{
  "provider": "aws",
  "provider_account_id": "123456789012",
  "name": "AWS Production Demo",
  "environment": "production"
}'
$accountId = $account.id

$project = Invoke-RestMethod -Method Post -Uri "$BASE/organizations/$orgId/projects" -Headers $headers -ContentType "application/json" -Body '{
  "name": "Checkout Platform",
  "code": "CHK-01",
  "monthly_budget_amount": "500.00",
  "budget_currency": "USD"
}'
```

- **Expected:** `201 Created` for organization (creator becomes `owner`), cloud account, and business project.

### Step 3 — Upload Billing and Utilization CSVs

```powershell
curl.exe -s -X POST "$BASE/organizations/$orgId/cloud-accounts/$accountId/ingestion/billing?declared_provider=aws" `
  -H "Authorization: Bearer $($login.access_token)" `
  -F "file=@docs/samples/demo_aws_billing.csv;type=text/csv"

curl.exe -s -X POST "$BASE/organizations/$orgId/cloud-accounts/$accountId/ingestion/utilization?declared_provider=aws" `
  -H "Authorization: Bearer $($login.access_token)" `
  -F "file=@docs/samples/demo_aws_utilization.csv;type=text/csv"
```

- **Expected:** `201 Created` with `"status":"completed"`, `"inserted_rows":11` (billing) and `"inserted_rows":15` (utilization), `0` error rows.

### Step 4 — Query Cost Analytics, Anomalies, and Utilization Findings

```powershell
# Total organization spend ($480.000000 USD)
Invoke-RestMethod -Uri "$BASE/organizations/$orgId/analytics/cost-summary" -Headers $headers

# Daily cost breakdown by resource
Invoke-RestMethod -Uri "$BASE/organizations/$orgId/analytics/resources" -Headers $headers

# Cost anomaly detection for spike day 2026-11-17 (organization, account, and AmazonEC2 anomalies)
Invoke-RestMethod -Uri "$BASE/organizations/$orgId/analytics/anomalies?start_date=2026-11-17T00:00:00Z&end_date=2026-11-18T00:00:00Z" -Headers $headers

# Resource utilization overview and findings over the 2026-11-10..2026-11-18 window
$win = "start_date=2026-11-10T00:00:00Z&end_date=2026-11-18T00:00:00Z"
Invoke-RestMethod -Uri "$BASE/organizations/$orgId/analytics/resource-utilization?$win" -Headers $headers
Invoke-RestMethod -Uri "$BASE/organizations/$orgId/analytics/resource-findings?$win" -Headers $headers
```

- **Expected:**
  - `cost-summary` reports `net_cost: "480.000000"` in `USD`.
  - `anomalies` flags the `2026-11-17` `$300.000000` organization spike (`i-0demo111idle0001` `$180` + `i-0demo222under002` `$120`) against the ~`$20.00` Median/MAD baseline.
  - `resource-findings` classifies `i-0demo111idle0001` as `idle` and `i-0demo222under002` as `underutilized`.

### Step 5 — Generate, Persist, and List Recommendations

```powershell
$gen = Invoke-RestMethod -Method Post -Uri "$BASE/organizations/$orgId/recommendations/generate" -Headers $headers -ContentType "application/json" -Body '{
  "start_date": "2026-11-10T00:00:00Z",
  "end_date": "2026-11-18T00:00:00Z",
  "expires_in_days": 14
}'

# List persisted recommendations (supports status, category, source_cloud_account_id, source_business_project_id, limit, offset)
$recs = Invoke-RestMethod -Uri "$BASE/organizations/$orgId/recommendations" -Headers $headers
$idleRecId = ($recs.items | Where-Object { $_.source_provider_resource_id -eq "i-0demo111idle0001" }).id
$underRecId = ($recs.items | Where-Object { $_.source_provider_resource_id -eq "i-0demo222under002" }).id

# Retrieve single recommendation by ID
Invoke-RestMethod -Uri "$BASE/organizations/$orgId/recommendations/$idleRecId" -Headers $headers
```

- **Expected:** `generated_count: 2`, `existing_count: 0`. Re-running `/generate` while active returns `generated_count: 0`, `existing_count: 2` without overwriting snapshots or duplicating audit logs.
- `i-0demo111idle0001` is persisted as `idle_resource_shutdown` (`primary_currency: "USD"`, `estimated_net_savings` calculated at `85%` of observed period spend); `i-0demo222under002` is persisted as `rightsizing_review` (`savings_availability: "unavailable"`).

### Step 6 — Approve and Reject Recommendations

```powershell
# Approve the idle shutdown recommendation (Owner or Admin only)
Invoke-RestMethod -Method Post -Uri "$BASE/organizations/$orgId/recommendations/$idleRecId/approve" -Headers $headers -ContentType "application/json" -Body '{
  "reason": "Approved for snapshot and stop during demo window."
}'

# Reject the underutilized review recommendation (mandatory reason)
Invoke-RestMethod -Method Post -Uri "$BASE/organizations/$orgId/recommendations/$underRecId/reject" -Headers $headers -ContentType "application/json" -Body '{
  "reason": "Retaining m5.xlarge headroom for peak batch traffic."
}'
```

- **Expected:** Both return `200 OK` with updated `status` (`"approved"` and `"rejected"`), `decided_by_user_id`, `decided_at`, and `decision_reason`. Repeating either call returns `409 Conflict`.

### Step 7 — Simulate the Approved Recommendation & Retrieve Execution

```powershell
# Run safe deterministic simulation (Owner or Admin only; once per recommendation)
Invoke-RestMethod -Method Post -Uri "$BASE/organizations/$orgId/recommendations/$idleRecId/simulate" -Headers $headers

# Retrieve execution details (any active organization member)
Invoke-RestMethod -Uri "$BASE/organizations/$orgId/recommendations/$idleRecId/execution" -Headers $headers
```

- **Expected:** `200 OK` with `execution_mode: "simulation"`, `status: "completed"`, `before_state`, `after_state` (`"stopped_or_decommissioned_simulated"`), `execution_result` (`is_simulated: true`, `cloud_changes_applied: false`, `realized_savings: false`, currency-explicit `Decimal` estimates, assumptions, limitations), and recommendation transitioned to `status: "simulated"`. A second `/simulate` call returns `409 Conflict`.

### Step 8 — Retrieve Immutable Audit History

```powershell
Invoke-RestMethod -Uri "$BASE/organizations/$orgId/audit-logs?page=1&page_size=20" -Headers $headers
```

- **Expected:** `200 OK` with `total_count: 6` ordered newest `created_at` first (`id` tie-breaker), containing:
  - `generated` (x2)
  - `approved` (`idle_resource_shutdown`)
  - `rejected` (`rightsizing_review`)
  - `simulation_started` (`execution_id` linked)
  - `simulation_completed` (`execution_id` linked, `previous_status: "approved"`, `new_status: "simulated"`)

---

## 5. Known MVP Limitations

- **Simulation-only execution:** No AWS/Azure/GCP SDK calls are executed; simulated savings represent deterministic projections from historical CSV snapshots.
- **Historical window parameters in demo queries:** Because `demo_aws_billing.csv` and `demo_aws_utilization.csv` use fixed `2026-11` dates for reproducibility, pass `start_date` and `end_date` query parameters as shown above (omitting them defaults utilization windows to `now_utc - 7 days`).
- **Unregistered CSV resources show as `Unassigned` project:** CSV ingestion preserves `business_project_id = null` for resources not pre-registered in `cloud_resources`, and there is currently no public API endpoint to insert `cloud_resources` rows directly.
- **Lazy expiration / no scheduled background worker:** Expired recommendations transition to `expired` lazily when acted upon via `/approve`, `/reject`, or `/simulate`.

---

## 6. Automated End-to-End Verification

The exact walkthrough above—using `docs/samples/demo_aws_billing.csv` and `docs/samples/demo_aws_utilization.csv`—is automated in `tests/test_mvp_e2e_workflow.py`. Run it against the configured PostgreSQL database with:

```powershell
.venv\Scripts\python.exe -m pytest tests/test_mvp_e2e_workflow.py -v
```
