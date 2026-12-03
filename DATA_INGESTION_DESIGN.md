# CloudCost AI – Standardized Cloud Billing and Resource Utilization Data Design

> **Status:** Final Approved Architecture Specification (Documentation Only)  
> **Target Database:** PostgreSQL 18 (SQLAlchemy 2.x + Psycopg 3 + Alembic)  
> **Prerequisites:** Core 6-table domain schema (`organizations`, `users`, `organization_memberships`, `cloud_accounts`, `business_projects`, `cloud_resources`)

---

## 1. Purpose and Scope

This document is the single authoritative specification for **CloudCost AI**'s standardized CSV data ingestion milestone: ingesting billing and resource utilization CSV exports from **AWS**, **Azure**, and **GCP**, and normalizing them into a provider-independent PostgreSQL schema.

This stage covers **documentation and schema design only**. It defines **three new entities** and **one prerequisite constraint update** on `cloud_resources` for the next Alembic migration:

1. **`ingestion_batches`** — tracks every CSV upload attempt (`processing`, `completed`, `failed`), file metadata, uploader provenance, row counts, and row-numbered validation errors.
2. **`billing_records`** — stores normalized, fixed-precision financial cost and usage line items across billing periods and usage categories.
3. **`resource_utilization_metrics`** — stores immutable, normalized time-series or windowed resource telemetry measurements (CPU, memory, network, storage, etc.).
4. **Foundational prerequisite (`cloud_resources`):** Add `UNIQUE (id, organization_id)` named `uq_cloud_resources_id_org` in the next migration so `billing_records` and `resource_utilization_metrics` can enforce tenant-safe composite foreign keys on `cloud_resource_id`.

All six foundational entities and their approved relationships remain unchanged. Billing records and utilization metrics are stored in separate tables so financial invoice data and variable-granularity telemetry remain decoupled.

---

## 2. Entity Relationship Overview

```mermaid
erDiagram
    ORGANIZATIONS ||--o{ INGESTION_BATCHES : "owns"
    CLOUD_ACCOUNTS ||--o{ INGESTION_BATCHES : "receives"
    USERS |o--o{ INGESTION_BATCHES : "uploads (optional)"

    INGESTION_BATCHES ||--o{ BILLING_RECORDS : "tracks"
    ORGANIZATIONS ||--o{ BILLING_RECORDS : "isolates"
    CLOUD_ACCOUNTS ||--o{ BILLING_RECORDS : "generates"
    BUSINESS_PROJECTS |o--o{ BILLING_RECORDS : "attributes (optional)"
    CLOUD_RESOURCES |o--o{ BILLING_RECORDS : "links (optional)"

    INGESTION_BATCHES ||--o{ RESOURCE_UTILIZATION_METRICS : "tracks"
    ORGANIZATIONS ||--o{ RESOURCE_UTILIZATION_METRICS : "isolates"
    CLOUD_ACCOUNTS ||--o{ RESOURCE_UTILIZATION_METRICS : "reports"
    BUSINESS_PROJECTS |o--o{ RESOURCE_UTILIZATION_METRICS : "attributes (optional)"
    CLOUD_RESOURCES |o--o{ RESOURCE_UTILIZATION_METRICS : "links (optional)"
```

- **No automatic resource creation:** CSV ingestion never creates `cloud_resources` rows automatically. If a `provider_resource_id` is not registered in `cloud_resources` for that cloud account, `cloud_resource_id` is stored as `NULL` while `provider_resource_id` is preserved for future reconciliation.
- **Nullable billing resource identity:** On `billing_records`, `provider_resource_id` and `cloud_resource_id` are both nullable so account-level charges (taxes, support fees, credits) are stored cleanly alongside resource-level charges.

---

## 3. Prerequisite Update to `cloud_resources`

In the next Alembic migration (alongside the three new ingestion entities), add one composite unique constraint to `cloud_resources`:

- **`uq_cloud_resources_id_org`:** `UNIQUE (id, organization_id)`

This mirrors `uq_cloud_accounts_id_org` and `uq_business_projects_id_org` so `billing_records` and `resource_utilization_metrics` can enforce `(cloud_resource_id, organization_id) -> cloud_resources(id, organization_id)` at the database level. No existing columns, types, or constraints on the six foundational tables are modified.

---

## 4. `ingestion_batches`

Tracks every CSV upload for an organization and cloud account, owning all file-level provenance, upload status, row counts, and validation diagnostics.

### 4.1 Columns & PostgreSQL Data Types

| Column | PostgreSQL Type | Required / Optional | Constraints & Defaults | Description |
| :--- | :--- | :--- | :--- | :--- |
| `id` | `UUID` | Required | `PRIMARY KEY` | Surrogate batch identifier (`uuid.uuid4` Python default) |
| `organization_id` | `UUID` | Required | `NOT NULL`, `FK -> organizations.id` (`ON DELETE CASCADE`) | Owning tenant workspace |
| `cloud_account_id` | `UUID` | Required | `NOT NULL` | Target cloud account (via composite FK below) |
| `uploaded_by_user_id` | `UUID` | Optional | `NULL`, `FK -> users.id` (`ON DELETE SET NULL`) | Authenticated user who uploaded the CSV |
| `data_type` | `VARCHAR(30)` | Required | `NOT NULL` | Type of standardized CSV (`billing` or `utilization`) |
| `source_file_name` | `VARCHAR(255)` | Required | `NOT NULL` | Sanitized CSV basename (no client directory paths) |
| `file_sha256` | `CHAR(64)` | Required | `NOT NULL` | Lowercase SHA-256 hex digest of raw uploaded file bytes |
| `file_size_bytes` | `BIGINT` | Required | `NOT NULL` | Uploaded CSV file size in bytes |
| `status` | `VARCHAR(20)` | Required | `NOT NULL`, `DEFAULT 'processing'` | Batch status (`processing`, `completed`, or `failed`) |
| `total_rows` | `INTEGER` | Required | `NOT NULL`, `DEFAULT 0` | Total data rows inspected (excluding header) |
| `inserted_rows` | `INTEGER` | Required | `NOT NULL`, `DEFAULT 0` | Newly inserted data rows |
| `duplicate_rows` | `INTEGER` | Required | `NOT NULL`, `DEFAULT 0` | Rows skipped by `ON CONFLICT DO NOTHING` (`0` on failed batches) |
| `error_rows` | `INTEGER` | Required | `NOT NULL`, `DEFAULT 0` | Count of invalid rows detected during validation |
| `error_summary` | `JSONB` | Required | `NOT NULL`, `DEFAULT '[]'` | Bounded list of row-numbered validation errors (`[{"row": 12, "field": "cost_amount", "message": "..."}]`) |
| `error_message` | `TEXT` | Optional | `NULL` | Safe batch-level failure summary when `status = 'failed'` |
| `created_at` | `TIMESTAMPTZ` | Required | `NOT NULL`, `DEFAULT now()` | UTC timestamp when batch processing began |
| `completed_at` | `TIMESTAMPTZ` | Optional | `NULL` | UTC timestamp when batch reached `completed` or `failed` |

### 4.2 Constraints & Indexes

- **Primary Key:** `PK (id)`
- **Unique Constraints:**
  - `uq_ingestion_batches_id_org`: `UNIQUE (id, organization_id)` — supports tenant-safe composite foreign keys from `billing_records` and `resource_utilization_metrics`.
- **Foreign Keys:**
  - `fk_ingestion_batches_organization_id`: `(organization_id) -> organizations(id) ON DELETE CASCADE`
  - `fk_ingestion_batches_cloud_account_org`: `(cloud_account_id, organization_id) -> cloud_accounts(id, organization_id) ON DELETE CASCADE`
  - `fk_ingestion_batches_uploaded_by_user`: `(uploaded_by_user_id) -> users(id) ON DELETE SET NULL`
- **Check Constraints:**
  - `ck_ingestion_batches_data_type`: `data_type IN ('billing', 'utilization')`
  - `ck_ingestion_batches_file_size`: `file_size_bytes >= 0`
  - `ck_ingestion_batches_status`: `status IN ('processing', 'completed', 'failed')`
  - `ck_ingestion_batches_row_counts`: `total_rows >= 0 AND inserted_rows >= 0 AND duplicate_rows >= 0 AND error_rows >= 0`
  - `ck_ingestion_batches_completed_after_created`: `completed_at IS NULL OR completed_at >= created_at`
- **Indexes:**
  - `ix_ingestion_batches_org_created`: `(organization_id, created_at)` — lists upload history per organization.
  - `ix_ingestion_batches_account_checksum`: `(cloud_account_id, file_sha256)` — identifies exact file re-uploads per cloud account.

### 4.3 Tracking Validation Errors and Upload Outcomes
Every upload creates an `ingestion_batches` row with `status = 'processing'`. If CSV validation finds any invalid row (or if insertion fails), `status` transitions to `'failed'`, `error_rows`, `error_summary` (capped to a bounded sample such as the first 100 errors), `error_message`, and `completed_at` are recorded, and zero billing/utilization rows remain persisted. When validation and insertion succeed, `status` transitions to `'completed'` with exact `total_rows`, `inserted_rows`, `duplicate_rows`, `error_rows = 0`, and `completed_at`.

---

## 5. `billing_records`

Represents a single normalized cost (and optional usage) line item imported from a cloud billing CSV export. Multiple billing records can exist for the same resource across different billing periods, usage intervals, regions, and usage categories.

### 5.1 Columns & PostgreSQL Data Types

| Column | PostgreSQL Type | Required / Optional | Constraints & Defaults | Description |
| :--- | :--- | :--- | :--- | :--- |
| `id` | `UUID` | Required | `PRIMARY KEY` | Surrogate record identifier (`uuid.uuid4` Python default) |
| `organization_id` | `UUID` | Required | `NOT NULL`, `FK -> organizations.id` (`ON DELETE CASCADE`) | Owning tenant workspace |
| `cloud_account_id` | `UUID` | Required | `NOT NULL` | Owning cloud account (via composite FK below) |
| `business_project_id` | `UUID` | Optional | `NULL` | Optional internal business project attribution (via composite FK below) |
| `cloud_resource_id` | `UUID` | Optional | `NULL` | Optional link to registered `cloud_resources.id` (via composite FK below; `NULL` if unregistered or account-level) |
| `source_batch_id` | `UUID` | Required | `NOT NULL` | Originating `ingestion_batches.id` (via composite FK below) |
| `source_row_number` | `INTEGER` | Required | `NOT NULL` | 1-based data row index within the source CSV |
| `provider_resource_id` | `VARCHAR(512)` | Optional | `NULL` | Cloud-native resource ID from CSV when available (`NULL` for account-level charges) |
| `provider` | `VARCHAR(20)` | Required | `NOT NULL` | Cloud provider code (`aws`, `azure`, `gcp`), derived from `cloud_accounts.provider` |
| `provider_service` | `VARCHAR(150)` | Required | `NOT NULL` | Provider service name (e.g., `AmazonEC2`, `Support`, `Cloud SQL`) |
| `region` | `VARCHAR(100)` | Optional | `NULL` | Cloud region or location (`NULL` for global/account-level charges) |
| `billing_period_start` | `TIMESTAMPTZ` | Required | `NOT NULL` | Start of the billing/invoice period (UTC) |
| `billing_period_end` | `TIMESTAMPTZ` | Required | `NOT NULL` | End of the billing/invoice period (UTC) |
| `usage_start_at` | `TIMESTAMPTZ` | Optional | `NULL` | Usage interval start timestamp when supplied (UTC) |
| `usage_end_at` | `TIMESTAMPTZ` | Optional | `NULL` | Usage interval end timestamp when supplied (UTC) |
| `usage_type` | `VARCHAR(255)` | Optional | `NULL` | Usage category or SKU description when supplied (e.g., `BoxUsage:t3.medium`) |
| `usage_quantity` | `NUMERIC(18, 6)` | Optional | `NULL` | Fixed-precision usage quantity when supplied (never float; never fabricated) |
| `usage_unit` | `VARCHAR(64)` | Optional | `NULL` | Normalized usage unit when supplied (e.g., `hours`, `gb_month`, `bytes`) |
| `cost_amount` | `NUMERIC(18, 6)` | Required | `NOT NULL` | Fixed-precision financial cost amount (never float; negative values allowed for credits/refunds) |
| `currency` | `CHAR(3)` | Required | `NOT NULL` | Explicit ISO 4217 currency code (e.g., `USD`, `INR`, `EUR`) |
| `pricing_model` | `VARCHAR(50)` | Optional | `NULL` | Pricing model when supplied (`on_demand`, `reserved`, `savings_plan`, `spot`, `committed_use`, `other`) |
| `source_line_item_id` | `VARCHAR(255)` | Optional | `NULL` | Provider-native line-item ID when exported (e.g., AWS `identity/LineItemId`) |
| `idempotency_key` | `CHAR(64)` | Required | `NOT NULL` | Deterministic SHA-256 hex digest preventing duplicate ingestion |
| `raw_payload` | `JSONB` | Required | `NOT NULL`, `DEFAULT '{}'` | Selected provider-specific fields preserved for audit and troubleshooting |
| `created_at` | `TIMESTAMPTZ` | Required | `NOT NULL`, `DEFAULT now()` | UTC record creation timestamp |

### 5.2 Constraints & Indexes

- **Primary Key:** `PK (id)`
- **Foreign Keys:**
  - `fk_billing_records_organization_id`: `(organization_id) -> organizations(id) ON DELETE CASCADE`
  - `fk_billing_records_cloud_account_org`: `(cloud_account_id, organization_id) -> cloud_accounts(id, organization_id) ON DELETE CASCADE`
  - `fk_billing_records_business_project_org`: `(business_project_id, organization_id) -> business_projects(id, organization_id) ON DELETE RESTRICT`
  - `fk_billing_records_cloud_resource_org`: `(cloud_resource_id, organization_id) -> cloud_resources(id, organization_id) ON DELETE RESTRICT`
  - `fk_billing_records_source_batch_org`: `(source_batch_id, organization_id) -> ingestion_batches(id, organization_id) ON DELETE CASCADE`
- **Check Constraints:**
  - `ck_billing_records_provider`: `provider IN ('aws', 'azure', 'gcp')`
  - `ck_billing_records_billing_period_order`: `billing_period_end > billing_period_start`
  - `ck_billing_records_usage_window_order`: `usage_start_at IS NULL OR usage_end_at IS NULL OR usage_end_at >= usage_start_at`
  - `ck_billing_records_currency_iso`: `currency ~ '^[A-Z]{3}$'`
  - `ck_billing_records_pricing_model`: `pricing_model IS NULL OR pricing_model IN ('on_demand', 'reserved', 'savings_plan', 'spot', 'committed_use', 'other')`
  - `ck_billing_records_source_row_positive`: `source_row_number >= 1`
- **Unique Constraints:**
  - `uq_billing_records_account_idempotency`: `UNIQUE (cloud_account_id, idempotency_key)`
- **Indexes:**
  - `ix_billing_records_org_period_currency`: `(organization_id, currency, billing_period_start, billing_period_end)` — supports currency-explicit cost aggregation by period.
  - `ix_billing_records_org_account_period`: `(organization_id, cloud_account_id, billing_period_start)` — fast per-account breakdown.
  - `ix_billing_records_org_project_period`: `(organization_id, business_project_id, billing_period_start)` — fast per-project attribution queries.
  - `ix_billing_records_account_provider_resource`: `(cloud_account_id, provider_resource_id)` — supports resource reconciliation and per-resource spend history.
  - `ix_billing_records_source_batch`: `(organization_id, source_batch_id)` — supports batch audit and lookup.

### 5.3 Currency-Explicit Financial Rule
Every `cost_amount` has an explicit ISO 4217 `currency`. Downstream analysis, budgeting, anomaly detection, and savings calculations must **group by `currency`** and **never sum `cost_amount` across different currencies** without an explicit conversion step.

---

## 6. `resource_utilization_metrics`

Represents a single normalized, immutable resource utilization observation or windowed summary imported from a cloud monitoring CSV export. Storing one metric measurement per row avoids assuming every provider supplies every metric category.

### 6.1 Columns & PostgreSQL Data Types

| Column | PostgreSQL Type | Required / Optional | Constraints & Defaults | Description |
| :--- | :--- | :--- | :--- | :--- |
| `id` | `UUID` | Required | `PRIMARY KEY` | Surrogate record identifier (`uuid.uuid4` Python default) |
| `organization_id` | `UUID` | Required | `NOT NULL`, `FK -> organizations.id` (`ON DELETE CASCADE`) | Owning tenant workspace |
| `cloud_account_id` | `UUID` | Required | `NOT NULL` | Owning cloud account (via composite FK below) |
| `business_project_id` | `UUID` | Optional | `NULL` | Optional internal business project attribution (via composite FK below) |
| `cloud_resource_id` | `UUID` | Optional | `NULL` | Optional link to registered `cloud_resources.id` (via composite FK below; `NULL` if unregistered) |
| `source_batch_id` | `UUID` | Required | `NOT NULL` | Originating `ingestion_batches.id` (via composite FK below) |
| `source_row_number` | `INTEGER` | Required | `NOT NULL` | 1-based data row index within the source CSV |
| `provider_resource_id` | `VARCHAR(512)` | Required | `NOT NULL` | Cloud-native resource ID being measured |
| `provider` | `VARCHAR(20)` | Required | `NOT NULL` | Cloud provider code (`aws`, `azure`, `gcp`), derived from `cloud_accounts.provider` |
| `metric_name` | `VARCHAR(100)` | Required | `NOT NULL` | Normalized metric identifier (e.g., `cpu_utilization`, `memory_utilization`, `network_out_bytes`) |
| `metric_value` | `NUMERIC(18, 6)` | Required | `NOT NULL` | Fixed-precision measured value (never float) |
| `unit` | `VARCHAR(50)` | Required | `NOT NULL` | Normalized unit (e.g., `percent`, `bytes`, `bytes_per_second`, `count`) |
| `measured_at` | `TIMESTAMPTZ` | Required | `NOT NULL` | Primary measurement timestamp (UTC) |
| `window_start_at` | `TIMESTAMPTZ` | Optional | `NULL` | Optional aggregation window start timestamp (UTC) |
| `window_end_at` | `TIMESTAMPTZ` | Optional | `NULL` | Optional aggregation window end timestamp (UTC) |
| `aggregation_type` | `VARCHAR(30)` | Optional | `NULL` | Statistical aggregation when available (`average`, `maximum`, `minimum`, `sum`, `p95`, `sample`) |
| `idempotency_key` | `CHAR(64)` | Required | `NOT NULL` | Deterministic SHA-256 hex digest preventing duplicate metric ingestion |
| `raw_payload` | `JSONB` | Required | `NOT NULL`, `DEFAULT '{}'` | Selected provider-specific fields (raw metric name, namespace, dimensions) preserved for audit |
| `created_at` | `TIMESTAMPTZ` | Required | `NOT NULL`, `DEFAULT now()` | UTC record creation timestamp |

### 6.2 Constraints & Indexes

- **Primary Key:** `PK (id)`
- **Foreign Keys:**
  - `fk_utilization_organization_id`: `(organization_id) -> organizations(id) ON DELETE CASCADE`
  - `fk_utilization_cloud_account_org`: `(cloud_account_id, organization_id) -> cloud_accounts(id, organization_id) ON DELETE CASCADE`
  - `fk_utilization_business_project_org`: `(business_project_id, organization_id) -> business_projects(id, organization_id) ON DELETE RESTRICT`
  - `fk_utilization_cloud_resource_org`: `(cloud_resource_id, organization_id) -> cloud_resources(id, organization_id) ON DELETE RESTRICT`
  - `fk_utilization_source_batch_org`: `(source_batch_id, organization_id) -> ingestion_batches(id, organization_id) ON DELETE CASCADE`
- **Check Constraints:**
  - `ck_utilization_provider`: `provider IN ('aws', 'azure', 'gcp')`
  - `ck_utilization_window_order`: `window_start_at IS NULL OR window_end_at IS NULL OR window_end_at >= window_start_at`
  - `ck_utilization_aggregation_type`: `aggregation_type IS NULL OR aggregation_type IN ('average', 'maximum', 'minimum', 'sum', 'p95', 'sample')`
  - `ck_utilization_source_row_positive`: `source_row_number >= 1`
- **Unique Constraints:**
  - `uq_utilization_account_idempotency`: `UNIQUE (cloud_account_id, idempotency_key)`
- **Indexes:**
  - `ix_utilization_org_resource_metric_time`: `(organization_id, cloud_account_id, provider_resource_id, metric_name, measured_at)` — supports idle/underutilized detection and time-series queries.
  - `ix_utilization_org_project_time`: `(organization_id, business_project_id, measured_at)` — supports project-level utilization summaries.
  - `ix_utilization_source_batch`: `(organization_id, source_batch_id)` — supports batch audit and lookup.

---

## 7. Tenant Isolation

1. **Direct `organization_id` on every table:** `ingestion_batches`, `billing_records`, and `resource_utilization_metrics` all require `organization_id` (`NOT NULL`).
2. **Composite foreign keys & `MATCH SIMPLE` behavior:**
   - `(cloud_account_id, organization_id) -> cloud_accounts(id, organization_id)` (`uq_cloud_accounts_id_org`) ensures the account belongs to the organization.
   - `(source_batch_id, organization_id) -> ingestion_batches(id, organization_id)` (`uq_ingestion_batches_id_org`) ensures every row belongs to the same organization as its batch.
   - `(business_project_id, organization_id) -> business_projects(id, organization_id)` (`uq_business_projects_id_org`, `ON DELETE RESTRICT`) and `(cloud_resource_id, organization_id) -> cloud_resources(id, organization_id)` (`uq_cloud_resources_id_org`, `ON DELETE RESTRICT`) rely on PostgreSQL's default `MATCH SIMPLE` semantics: when `business_project_id` or `cloud_resource_id` is `NULL`, the FK is satisfied without violating `organization_id NOT NULL`; when non-null, PostgreSQL guarantees the referenced project or resource belongs to the exact same `organization_id`. Using `ON DELETE RESTRICT` keeps `organization_id` intact.
3. **Authenticated organization & uploader membership validation:**
   - The ingestion API must derive `organization_id` from the authenticated user's active workspace membership (never trusting unverified organization IDs in request bodies or CSV rows).
   - The service must verify that `uploaded_by_user_id` holds an authorized membership (`owner` or `admin`) in that exact `organization_id` and that `cloud_account_id` belongs to that `organization_id`.
4. **Provider derivation & mismatch rejection:**
   - `provider` on `billing_records` and `resource_utilization_metrics` is retained for fast single-table querying, **always derived from the selected `cloud_accounts.provider` record**. If a CSV or request specifies or implies a different provider, the ingestion service must reject it rather than trusting a client-supplied provider value.
5. **Source provenance without data-row bloat:**
   - Each data row records only `source_batch_id` and `source_row_number`, while `ingestion_batches` owns `source_file_name`, `file_sha256`, `file_size_bytes`, `uploaded_by_user_id`, and `status`. Selected provider-specific columns remain in `raw_payload` JSONB.

---

## 8. Idempotency

Both `billing_records` and `resource_utilization_metrics` enforce `UNIQUE (cloud_account_id, idempotency_key)` and insert rows using PostgreSQL `INSERT ... ON CONFLICT (cloud_account_id, idempotency_key) DO NOTHING`.

### Canonical Serialization Rules
- **Never include `source_batch_id` or `source_file_name` in `idempotency_key`:** Re-uploading the same data under a new batch or filename must yield the exact same key.
- **Never enforce uniqueness on `(cloud_account_id, provider_resource_id, billing_period_start)` alone:** One resource legitimately generates multiple charges (compute, storage, network transfer) within the same billing period.
- **Deterministic serialization & explicit `NULL` distinction:** Serialize the ordered field tuple as compact canonical JSON (`json.dumps(fields, separators=(",", ":"), ensure_ascii=False)`) before computing the lowercase SHA-256 hex digest:
  - SQL `NULL` (`None`) serializes as JSON `null`, explicitly distinguished from an empty string `""` and avoiding delimiter collisions.
  - Timestamps convert to UTC and serialize deterministically as `YYYY-MM-DDTHH:MM:SS.ffffffZ`.
  - Fixed-precision `Decimal` values (`cost_amount`, `usage_quantity`, `metric_value`) quantize to 6 decimal places matching `NUMERIC(18, 6)` and serialize via `format(val.quantize(Decimal("0.000001")), "f")` (never scientific notation or float formatting).

### 8.1 Billing Idempotency Formulas (`billing_records`)

- **When `source_line_item_id` is present:**
  ```text
  sha256(canonical_json([
    "billing_line_v1",
    organization_id,
    cloud_account_id,
    provider,
    source_line_item_id,
    provider_resource_id,          # null if absent
    provider_service,
    region,                        # null if absent
    billing_period_start_utc,
    billing_period_end_utc,
    usage_start_utc,               # null if absent
    usage_end_utc,                 # null if absent
    usage_type,                    # null if absent
    normalized_usage_quantity,     # null if absent
    usage_unit,                    # null if absent
    normalized_cost_amount,
    currency,
    pricing_model,                 # null if absent
  ]))
  ```
- **When `source_line_item_id` is absent:**
  ```text
  sha256(canonical_json([
    "billing_row_v1",
    organization_id,
    cloud_account_id,
    provider,
    provider_resource_id,          # null if absent
    provider_service,
    region,                        # null if absent
    billing_period_start_utc,
    billing_period_end_utc,
    usage_start_utc,               # null if absent
    usage_end_utc,                 # null if absent
    usage_type,                    # null if absent
    normalized_usage_quantity,     # null if absent
    usage_unit,                    # null if absent
    normalized_cost_amount,
    currency,
    pricing_model,                 # null if absent
    intra_file_occurrence_index,   # 0, 1, 2, ... for identical tuples within the same CSV
  ]))
  ```
  *`intra_file_occurrence_index`* preserves genuinely distinct identical rows within a single summarized CSV while still deduplicating when the same export is uploaded again.
- **Revised billing records:** Because all canonical normalized fields (including cost and usage values) are hashed, an unchanged re-upload yields the same `idempotency_key` and is skipped by `ON CONFLICT DO NOTHING`, whereas changed canonical fields produce a distinct `idempotency_key` and are preserved as a distinct historical record. The application does **not** automatically determine which record supersedes another.

### 8.2 Utilization Idempotency Formula (`resource_utilization_metrics`)

Utilization observations are **immutable** in the MVP. Use one deterministic formula:

```text
sha256(canonical_json([
  "util_v1",
  organization_id,
  cloud_account_id,
  provider,
  provider_resource_id,
  metric_name,
  measured_at_utc,
  window_start_utc,                # null if absent
  window_end_utc,                  # null if absent
  aggregation_type,                # null if absent
  normalized_metric_value,
  normalized_unit,
]))
```

- Always use `UNIQUE (cloud_account_id, idempotency_key)` with `ON CONFLICT (cloud_account_id, idempotency_key) DO NOTHING`.
- Identical observations are skipped; a changed metric value creates a distinct observation. Never use `ON CONFLICT DO UPDATE`.

---

## 9. AWS/Azure/GCP Normalization

> **Disclaimer:** The column mappings below are **illustrative examples** based on common AWS, Azure, and GCP export formats. They are **not** guaranteed universal provider schemas—actual export headers vary across report versions (e.g., legacy CUR vs. FOCUS), custom billing views, and selected portal columns. The ingestion layer uses configurable provider mapper profiles validated against `cloud_accounts.provider`.

### 9.1 Illustrative Billing CSV Mappings

| Canonical Field | AWS (Illustrative CUR / Billing CSV) | Azure (Illustrative Cost Management CSV) | GCP (Illustrative Cloud Billing CSV) |
| :--- | :--- | :--- | :--- |
| `provider_resource_id` | `lineItem/ResourceId` *(optional)* | `ResourceId` *(optional)* | `resource.name` or `resource.global_name` *(optional)* |
| `provider_service` | `lineItem/ProductCode` or `product/ProductName` | `MeterCategory` or `ConsumedService` | `service.description` |
| `region` | `product/region` or `product/location` | `ResourceLocation` | `location.region` or `location.location` |
| `billing_period_start` | `bill/BillingPeriodStartDate` | `BillingPeriodStartDate` | `invoice.month` (month start UTC) |
| `billing_period_end` | `bill/BillingPeriodEndDate` | `BillingPeriodEndDate` | `invoice.month` (next month start UTC) |
| `usage_start_at` | `lineItem/UsageStartDate` | `Date` (start of day UTC) | `usage_start_time` |
| `usage_end_at` | `lineItem/UsageEndDate` | `Date` (end of day UTC) | `usage_end_time` |
| `usage_type` | `lineItem/UsageType` | `MeterSubCategory` / `MeterName` | `sku.description` |
| `usage_quantity` | `lineItem/UsageAmount` | `Quantity` | `usage.amount` |
| `usage_unit` | `pricing/unit` | `UnitOfMeasure` | `usage.unit` |
| `cost_amount` | `lineItem/UnblendedCost` | `CostInBillingCurrency` (or `PreTaxCost`) | `cost` |
| `currency` | `lineItem/CurrencyCode` | `BillingCurrencyCode` | `currency` |
| `pricing_model` | `pricing/term` (`OnDemand`, `Reserved`, `Spot`) | `PricingModel` (`OnDemand`, `Reservation`, `Spot`) | Derived from SKU / `credits` metadata when available |
| `source_line_item_id` | `identity/LineItemId` | *(Often absent)* | *(Often absent)* |

### 9.2 Illustrative Utilization CSV Mappings

| Canonical Field | AWS (Illustrative CloudWatch CSV) | Azure (Illustrative Monitor CSV) | GCP (Illustrative Cloud Monitoring CSV) |
| :--- | :--- | :--- | :--- |
| `provider_resource_id` | `InstanceId` / `DBInstanceIdentifier` / `ResourceId` | `ResourceId` | `resource.labels.instance_id` / `resource_id` |
| `metric_name` | `CPUUtilization` -> `cpu_utilization`, `NetworkIn` -> `network_in_bytes` | `Percentage CPU` -> `cpu_utilization`, `Available Memory Bytes` -> `memory_available_bytes` | `compute.googleapis.com/instance/cpu/utilization` -> `cpu_utilization` |
| `metric_value` | `Average` / `Maximum` / `Value` | `Average` / `Maximum` / `Total` | `value` *(ratios `0.0–1.0` scaled to `0–100` `percent`)* |
| `unit` | `Percent` -> `percent`, `Bytes` -> `bytes` | `Percent` -> `percent`, `Bytes` -> `bytes` | `10^2.%` or ratio -> `percent`, `By` -> `bytes` |
| `measured_at` | `Timestamp` | `TimeGenerated` / `Timestamp` | `interval.end_time` or `timestamp` |
| `window_start_at` / `window_end_at` | Derived from `Period` + `Timestamp` if provided | Derived from `TimeGrain` if provided | `interval.start_time`, `interval.end_time` |
| `aggregation_type` | `Statistic` (`Average` -> `average`, `Maximum` -> `maximum`) | `AggregationType` | `reducer` / `aligner` (`ALIGN_MEAN` -> `average`, `ALIGN_MAX` -> `maximum`) |

### 9.3 Normalization Rules
- **Fixed-precision decimals:** Parse `cost_amount`, `usage_quantity`, and `metric_value` via `decimal.Decimal` (rejecting `NaN`, `Infinity`, and non-numeric values). Never use floating-point database types or float intermediate conversions for monetary amounts.
- **Units & percentages:** Scale declared ratio metrics (e.g., GCP `0.42` for `42%`) explicitly to `0–100` `percent`; trim and lowercase normalized unit strings.
- **Timestamps & codes:** Convert timestamps to timezone-aware UTC `TIMESTAMPTZ`; uppercase `currency` to 3-letter ISO 4217; normalize `pricing_model` and `aggregation_type` to canonical lowercase values.

---

## 10. Missing and Invalid Data

CloudCost AI must **never fabricate** missing billing amounts, usage quantities/units, or utilization metrics:

| Scenario | Policy | Handling Details |
| :--- | :--- | :--- |
| **Account-level billing charge without `provider_resource_id` or usage fields** (taxes, support fees, credits) | **Allow (`NULL`)** | Store `NULL` for `provider_resource_id`, `cloud_resource_id`, `usage_type`, `usage_quantity`, `usage_unit`, `usage_start_at`, and `usage_end_at`. Never invent `1.0` or `"unit"`. |
| **Unregistered `provider_resource_id`** | **Allow `cloud_resource_id = NULL`** | Preserve `provider_resource_id` for future reconciliation; do not auto-create `cloud_resources`. |
| **Missing `provider_resource_id` in utilization CSV** | **Invalid row** | Fails validation (telemetry rows must identify a resource). |
| **Missing metric category** (e.g., no `memory_utilization` exported) | **Omit / do not fabricate** | Never synthesize `0` or estimated measurements. |
| **Missing or invalid required fields** (missing `cost_amount`, invalid `currency`, `billing_period_end <= billing_period_start`, provider mismatch, malformed date/decimal) | **Fail batch atomically** | Record row number + field + safe error message in `ingestion_batches.error_summary` and persist zero data rows. |
| **Extra provider columns** (`charge_type`, `sku_id`, `namespace`, `meter_subcategory`) | **Preserve selectively** | Store relevant troubleshooting attributes in `raw_payload` JSONB and safely ignore unrelated columns. |

---

## 11. Example Records

### 11.1 Example Normalized `billing_records` Rows

| Field | Example 1: AWS EC2 Compute (Registered Resource) | Example 2: Azure Support Fee (Account-Level) | Example 3: GCP Cloud SQL (Unregistered Resource) |
| :--- | :--- | :--- | :--- |
| `organization_id` | `11111111-1111-4111-8111-111111111111` | `11111111-1111-4111-8111-111111111111` | `11111111-1111-4111-8111-111111111111` |
| `cloud_account_id` | `22222222-2222-4222-8222-222222222222` | `33333333-3333-4333-8333-333333333333` | `44444444-4444-4444-8444-444444444444` |
| `business_project_id` | `55555555-5555-4555-8555-555555555555` | `NULL` | `NULL` |
| `cloud_resource_id` | `66666666-6666-4666-8666-666666666666` | `NULL` | `NULL` |
| `source_batch_id` | `aaaa1111-1111-4111-8111-111111111111` | `bbbb2222-2222-4222-8222-222222222222` | `cccc3333-3333-4333-8333-333333333333` |
| `source_row_number` | `1` | `42` | `7` |
| `provider_resource_id` | `i-0abc123def4567890` | `NULL` | `projects/my-gcp/instances/orders-db` |
| `provider` | `aws` | `azure` | `gcp` |
| `provider_service` | `AmazonEC2` | `Support` | `Cloud SQL` |
| `region` | `us-east-1` | `NULL` | `asia-south1` |
| `billing_period_start` | `2026-11-01T00:00:00Z` | `2026-11-01T00:00:00Z` | `2026-11-01T00:00:00Z` |
| `billing_period_end` | `2026-12-01T00:00:00Z` | `2026-12-01T00:00:00Z` | `2026-12-01T00:00:00Z` |
| `usage_start_at` | `2026-11-15T10:00:00Z` | `NULL` | `2026-11-15T00:00:00Z` |
| `usage_end_at` | `2026-11-15T11:00:00Z` | `NULL` | `2026-11-16T00:00:00Z` |
| `usage_type` | `USE1-BoxUsage:t3.medium` | `NULL` | `DB-SSD-Storage-GB-Month` |
| `usage_quantity` | `1.000000` | `NULL` | `3.333333` |
| `usage_unit` | `hours` | `NULL` | `gb_month` |
| `cost_amount` | `0.041600` | `2400.000000` | `5.800000` |
| `currency` | `USD` | `INR` | `USD` |
| `pricing_model` | `on_demand` | `NULL` | `on_demand` |
| `source_line_item_id` | `cur-line-987654321` | `NULL` | `NULL` |
| `raw_payload` | `{"charge_type": "Usage", "instance_type": "t3.medium"}` | `{"charge_type": "Fee", "plan": "Standard Support"}` | `{"sku_id": "9F12-ABCD-3456"}` |

### 11.2 Example Normalized `resource_utilization_metrics` Rows

| Field | Example 1: AWS EC2 CPU | Example 2: Azure VM Network | Example 3: GCP Compute CPU |
| :--- | :--- | :--- | :--- |
| `organization_id` | `11111111-1111-4111-8111-111111111111` | `11111111-1111-4111-8111-111111111111` | `11111111-1111-4111-8111-111111111111` |
| `cloud_account_id` | `22222222-2222-4222-8222-222222222222` | `33333333-3333-4333-8333-333333333333` | `44444444-4444-4444-8444-444444444444` |
| `business_project_id` | `55555555-5555-4555-8555-555555555555` | `NULL` | `55555555-5555-4555-8555-555555555555` |
| `cloud_resource_id` | `66666666-6666-4666-8666-666666666666` | `NULL` | `99999999-9999-4999-8999-999999999999` |
| `source_batch_id` | `dddd4444-4444-4444-8444-444444444444` | `eeee5555-5555-4555-8555-555555555555` | `ffff6666-6666-4666-8666-666666666666` |
| `source_row_number` | `10` | `3` | `15` |
| `provider_resource_id` | `i-0abc123def4567890` | `/subscriptions/.../virtualMachines/api-vm-01` | `projects/my-gcp/zones/us-central1-a/instances/worker-1` |
| `provider` | `aws` | `azure` | `gcp` |
| `metric_name` | `cpu_utilization` | `network_out_bytes` | `cpu_utilization` |
| `metric_value` | `4.250000` | `1548290.000000` | `18.500000` |
| `unit` | `percent` | `bytes` | `percent` |
| `measured_at` | `2026-11-15T10:00:00Z` | `2026-11-15T10:00:00Z` | `2026-11-15T10:00:00Z` |
| `window_start_at` | `2026-11-15T10:00:00Z` | `2026-11-15T10:00:00Z` | `2026-11-15T09:55:00Z` |
| `window_end_at` | `2026-11-15T10:05:00Z` | `2026-11-15T10:05:00Z` | `2026-11-15T10:00:00Z` |
| `aggregation_type` | `average` | `sum` | `average` |
| `raw_payload` | `{"namespace": "AWS/EC2", "raw_metric": "CPUUtilization"}` | `{"raw_metric": "Network Out Total"}` | `{"raw_metric": "compute.googleapis.com/instance/cpu/utilization", "raw_unit": "10^2.%"}` |

---

## 12. Ingestion Pipeline

To process large CSV files in bounded memory while guaranteeing atomic MVP batch outcomes, the ingestion pipeline executes two streaming passes under strict transaction boundaries:

```mermaid
flowchart TD
    S0["Auth Check: Derive org from user membership, verify uploader role & cloud_account ownership, derive provider"] --> S1["Step 1: Create ingestion_batches (status='processing', SHA-256, size) & COMMIT"]
    S1 --> S2["Step 2: Stream complete CSV in bounded chunks (validate only, 0 data inserts)"]
    S2 --> C1{"Any validation errors?"}
    C1 -- Yes --> S3["Step 3: Update ingestion_batches to status='failed', error_rows, error_summary, completed_at & COMMIT"]
    C1 -- No --> S4["Step 4: Begin ONE DB transaction; stream chunks -> read-only resource lookup -> INSERT ... ON CONFLICT DO NOTHING -> update batch to status='completed'"]
    S4 --> C2{"All chunks & batch update succeeded?"}
    C2 -- Yes --> S5A["Step 5a: COMMIT once"]
    C2 -- No --> S5B["Step 5b: ROLLBACK entire data transaction (0 data rows persist); in a separate transaction mark batch 'failed' with safe error_message"]
```

### Exact Transaction Behavior (Atomic MVP)
1. **Step 1 (Audit Start):** Create the `ingestion_batches` record with `status = 'processing'` and **commit it** immediately so every upload attempt is auditable even if the process crashes mid-run.
2. **Step 2 (Streaming Validation Pass):** Stream and validate the complete CSV in bounded memory (e.g., 1,000–5,000 rows per chunk via `csv.DictReader` or chunked Pandas). Do **not** insert any `billing_records` or `resource_utilization_metrics` rows during this pass.
3. **Step 3 (Validation Failure):** If any row fails validation, update the `ingestion_batches` row to `status = 'failed'`, record `total_rows`, `error_rows`, row-numbered `error_summary`, `error_message`, and `completed_at`, commit, and persist **zero** billing or utilization records.
4. **Step 4 (Single Atomic Insertion Transaction):** If validation succeeds, start **one single database transaction** for the complete insertion pass. Stream validated chunks, resolve existing `cloud_resources` via read-only per-chunk lookups (`cloud_resource_id = NULL` if unregistered), insert each chunk via `INSERT ... ON CONFLICT (cloud_account_id, idempotency_key) DO NOTHING`, accumulate `inserted_rows` and `duplicate_rows`, and update the `ingestion_batches` row to `status = 'completed'`, `total_rows`, `inserted_rows`, `duplicate_rows`, `error_rows = 0`, and `completed_at` **within that same transaction**.
5. **Step 5 (Single Commit or Full Rollback):** **Commit once** after every chunk and the final batch update succeed. Chunking bounds application memory and SQL statement size—it does **not** commit chunks individually in the atomic MVP. If any database insertion or final batch update fails, **roll back the entire data transaction** so zero partial batch records remain; then, in a separate transaction, update the `ingestion_batches` record to `status = 'failed'` with `completed_at` and a safe `error_message`.

### Future Evolution for Very Large Files
When partial acceptance is needed later for multi-gigabyte files, the core schema requires no breaking changes: adding `'completed_with_errors'` to `ingestion_batches.status` (and optionally a dedicated quarantine table if row errors exceed a compact JSONB summary) enables single-pass valid-chunk commits while isolating malformed rows.

---

## 13. Final Approved Decisions

All architectural decisions for this milestone are finalized and approved:

1. **Three New Entities + One Prerequisite Constraint:** Implement `ingestion_batches`, `billing_records`, and `resource_utilization_metrics`, and add `uq_cloud_resources_id_org` (`UNIQUE (id, organization_id)`) to `cloud_resources` in the next migration.
2. **Nullable Billing Resource & Usage Fields:** `billing_records.provider_resource_id`, `cloud_resource_id`, `business_project_id`, `usage_type`, `usage_quantity`, `usage_unit`, `usage_start_at`, `usage_end_at`, `pricing_model`, `source_line_item_id`, and `region` are nullable when absent from provider exports; missing usage fields are never fabricated.
3. **No Automatic Resource Creation:** CSV ingestion never auto-creates `cloud_resources`; unregistered `provider_resource_id` values store `cloud_resource_id = NULL` while preserving `provider_resource_id` for future reconciliation.
4. **Account-Derived Provider:** `provider` is retained on billing and utilization rows for convenience, always derived from `cloud_accounts.provider`, and mismatched CSV/request providers are rejected.
5. **Membership & Tenant Verification:** The API derives `organization_id` from authenticated workspace membership, validates that `uploaded_by_user_id` is an authorized member (`owner` or `admin`) of that organization, and verifies `cloud_account_id` ownership.
6. **Composite Foreign Keys & `MATCH SIMPLE`:** Tenant-safe composite FKs enforce same-organization integrity across `cloud_accounts` (`ON DELETE CASCADE`), `ingestion_batches` (`ON DELETE CASCADE`), `business_projects` (`ON DELETE RESTRICT`), and `cloud_resources` (`ON DELETE RESTRICT`).
7. **Fixed-Precision Numerics & Explicit Currency:** `NUMERIC(18, 6)` is used for monetary amounts, usage quantities, and metric values (never float); `currency` is explicit ISO 4217 `CHAR(3)`, and cross-currency summation without conversion is forbidden.
8. **Deterministic Idempotency (`ON CONFLICT DO NOTHING`):** Both tables enforce `UNIQUE (cloud_account_id, idempotency_key)` with `ON CONFLICT DO NOTHING` (no `DO UPDATE`), excluding `source_batch_id` and `source_file_name`, preserving revised billing records as distinct historical rows, and treating utilization observations as immutable.
9. **Atomic Two-Pass Streaming MVP:** Complete CSV validation runs in bounded memory before any data inserts; valid batches commit in a single atomic transaction after all chunks succeed, while any validation or DB failure leaves zero data rows persisted and marks `ingestion_batches` as `'failed'`.
