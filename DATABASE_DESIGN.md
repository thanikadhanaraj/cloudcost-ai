# CloudCost AI – Initial Database Domain Design

> **Status:** Revised Architecture Specification (Documentation Only)  
> **Target Database:** PostgreSQL 18 (SQLAlchemy 2.x + Psycopg 3 + Alembic)

---

## 1. Purpose & Scope

This document defines the initial core database entities, columns, constraints, and relationships for **CloudCost AI**. These tables establish the multi-tenant foundation for:

- **Organizations** (isolated customer workspaces)
- **Users** and role-based **Organization Memberships**
- **Cloud Accounts** (AWS, Azure, and GCP accounts, initially populated from standardized CSV billing and utilization exports)
- **Business Projects** (internal company teams, products, or cost centers with optional currency-aware budgets)
- **Cloud Resources** (cloud infrastructure items owned by a cloud account and optionally mapped to a business project)

Future tables—such as standardized billing line items, resource utilization metrics, anomaly events, optimization analyses/recommendations, approval workflows, simulated execution logs, and RAG knowledge documents—will build on top of these six foundational entities.

---

## 2. Entity Relationship Diagram

```mermaid
erDiagram
    ORGANIZATIONS ||--o{ ORGANIZATION_MEMBERSHIPS : "has members"
    USERS ||--o{ ORGANIZATION_MEMBERSHIPS : "belongs to"
    ORGANIZATIONS ||--o{ CLOUD_ACCOUNTS : "owns"
    ORGANIZATIONS ||--o{ BUSINESS_PROJECTS : "defines"
    ORGANIZATIONS ||--o{ CLOUD_RESOURCES : "isolates"
    CLOUD_ACCOUNTS ||--o{ CLOUD_RESOURCES : "contains"
    BUSINESS_PROJECTS |o--o{ CLOUD_RESOURCES : "groups (optional)"

    ORGANIZATIONS {
        uuid id PK
        varchar name
        varchar slug UK
        boolean is_active
        timestamptz created_at
        timestamptz updated_at
    }

    USERS {
        uuid id PK
        varchar email UK
        varchar full_name
        varchar password_hash
        boolean is_active
        timestamptz created_at
        timestamptz updated_at
    }

    ORGANIZATION_MEMBERSHIPS {
        uuid id PK
        uuid organization_id FK
        uuid user_id FK
        varchar role
        timestamptz created_at
        timestamptz updated_at
    }

    CLOUD_ACCOUNTS {
        uuid id PK
        uuid organization_id FK
        varchar provider
        varchar provider_account_id
        varchar name
        varchar environment
        boolean is_active
        timestamptz created_at
        timestamptz updated_at
    }

    BUSINESS_PROJECTS {
        uuid id PK
        uuid organization_id FK
        varchar name
        varchar code
        text description
        numeric monthly_budget_amount
        char budget_currency
        boolean is_active
        timestamptz created_at
        timestamptz updated_at
    }

    CLOUD_RESOURCES {
        uuid id PK
        uuid organization_id FK
        uuid cloud_account_id FK
        uuid business_project_id FK
        varchar provider_resource_id
        varchar resource_name
        varchar resource_type
        varchar provider_service
        varchar region
        varchar status
        jsonb tags
        timestamptz created_at
        timestamptz updated_at
    }
```

---

## 3. Understanding Relationships (One-to-Many vs. Many-to-Many)

- **One-to-Many (`1:N`):** One parent record can own multiple child records, while each child record belongs to exactly one parent.
  - Examples in CloudCost AI:
    - One **Organization** owns many **Cloud Accounts**.
    - One **Organization** defines many **Business Projects**.
    - One **Cloud Account** contains many **Cloud Resources**.
    - One **Business Project** can have many **Cloud Resources** mapped to it (each resource maps to at most one business project, or remains unmapped when `business_project_id` is `NULL`).
- **Many-to-Many (`M:N`):** Multiple records on both sides can be associated with each other. Relational databases represent this using an explicit **junction (join) table**.
  - Example in CloudCost AI:
    - **Organizations <-> Users** via **Organization Memberships**: One organization can have many users, and one user can belong to multiple organizations. Storing `organization_memberships` as its own table lets us store per-workspace attributes such as the user's `role` (`owner`, `admin`, `member`).

---

## 4. Detailed Entity Specifications

**Shared Table Conventions (all six entities):**
- **`id` (`UUID`, `PRIMARY KEY`):** Generated on the application side using Python's `uuid.uuid4` as the SQLAlchemy column `default` when new ORM records are created.
- **`created_at` (`TIMESTAMPTZ`, `NOT NULL`, `DEFAULT now()`):** UTC creation timestamp.
- **`updated_at` (`TIMESTAMPTZ`, `NOT NULL`, `DEFAULT now()`):** Refreshed automatically via SQLAlchemy's `onupdate` mechanism during ORM updates. Direct SQL `UPDATE` statements executed outside the ORM must explicitly update `updated_at`.

### 4.1 `organizations`
Represents a separate customer company workspace. Every tenant-owned record in the system belongs to an organization.

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY` | Surrogate workspace identifier (`uuid.uuid4` default) |
| `name` | `VARCHAR(255)` | `NOT NULL` | Display name of the company/workspace |
| `slug` | `VARCHAR(100)` | `NOT NULL`, `UNIQUE` | URL-safe, human-readable unique identifier (e.g., `acme-corp`) |
| `is_active` | `BOOLEAN` | `NOT NULL`, `DEFAULT true` | Enables soft deactivation without deleting historical cost data |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT now()` | Record creation timestamp (UTC) |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT now()` | Last update timestamp (UTC; SQLAlchemy `onupdate`) |

**Key Constraints & Indexes:**
- `PK`: `(id)`
- `UQ`: `(slug)`

---

### 4.2 `users`
Represents individual human users who authenticate with email and password and access one or more organization workspaces.

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY` | Surrogate user identifier (`uuid.uuid4` default) |
| `email` | `VARCHAR(320)` | `NOT NULL`, `UNIQUE` | Normalized email address used for sign-in |
| `full_name` | `VARCHAR(255)` | `NOT NULL` | User's display name |
| `password_hash` | `VARCHAR(255)` | `NOT NULL` | Salted cryptographic password hash for email/password authentication |
| `is_active` | `BOOLEAN` | `NOT NULL`, `DEFAULT true` | Allows suspending a user account globally |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT now()` | Record creation timestamp (UTC) |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT now()` | Last update timestamp (UTC; SQLAlchemy `onupdate`) |

**Key Constraints & Notes:**
- `PK`: `(id)`
- `UQ`: `(email)`
- **Email Normalization & Uniqueness:** Application logic must trim surrounding whitespace and convert `email` to lowercase before storing or querying user records. The initial version relies on the standard `UNIQUE` constraint on `email`, deferring a functional unique index on `LOWER(email)` unless future requirements justify it.

---

### 4.3 `organization_memberships`
Links `users` to `organizations` and stores each user's role within that specific workspace.

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY` | Surrogate membership identifier (`uuid.uuid4` default) |
| `organization_id` | `UUID` | `NOT NULL`, `FK -> organizations.id` (`ON DELETE CASCADE`) | Target workspace |
| `user_id` | `UUID` | `NOT NULL`, `FK -> users.id` (`ON DELETE CASCADE`) | Member user |
| `role` | `VARCHAR(20)` | `NOT NULL`, `CHECK (role IN ('owner', 'admin', 'member'))` | Workspace permission level |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT now()` | When the membership was created |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT now()` | Last role/membership update timestamp (UTC; SQLAlchemy `onupdate`) |

**Key Constraints & Indexes:**
- `PK`: `(id)`
- `UQ`: `(organization_id, user_id)` — prevents duplicate memberships for the same user in the same organization.
- `CHECK`: `role IN ('owner', 'admin', 'member')` — enforces valid workspace roles using `VARCHAR` + `CHECK`.
- `INDEX`: `(user_id)` and `(organization_id)` for fast lookup of a user's workspaces or an organization's members.
- **Multiple Owners Allowed:** An organization may intentionally have multiple users with the `owner` role (such as co-founders or backup administrators). Application/service logic must prevent removing or demoting the **final remaining owner** of an organization so a workspace cannot become ownerless.

---

### 4.4 `cloud_accounts`
Represents a cloud provider account, subscription, or cloud project registered under an organization (e.g., an AWS Account, Azure Subscription, or GCP Project). **No cloud provider credentials or secrets are stored in this table.**

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY` | Surrogate internal cloud account identifier (`uuid.uuid4` default) |
| `organization_id` | `UUID` | `NOT NULL`, `FK -> organizations.id` (`ON DELETE CASCADE`) | Owning workspace |
| `provider` | `VARCHAR(20)` | `NOT NULL`, `CHECK (provider IN ('aws', 'azure', 'gcp'))` | Cloud provider code |
| `provider_account_id` | `VARCHAR(128)` | `NOT NULL` | External provider identifier (AWS Account ID, Azure Subscription ID, or GCP Project ID) |
| `name` | `VARCHAR(255)` | `NOT NULL` | Friendly workspace label (e.g., `"AWS Production"`) |
| `environment` | `VARCHAR(50)` | `NULL` | Optional label such as `production`, `staging`, `development` |
| `is_active` | `BOOLEAN` | `NOT NULL`, `DEFAULT true` | Whether ingestion/analysis is active for this account |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT now()` | Record creation timestamp (UTC) |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT now()` | Last update timestamp (UTC; SQLAlchemy `onupdate`) |

**Key Constraints & Indexes:**
- `PK`: `(id)`
- `CHECK`: `provider IN ('aws', 'azure', 'gcp')` — restricts cloud provider values to AWS, Azure, and GCP using `VARCHAR` + `CHECK`.
- `UQ`: `(organization_id, provider, provider_account_id)` — prevents registering the same external cloud account twice inside one organization while keeping organizations isolated from each other.
- `UQ`: `(organization_id, name)` — prevents ambiguous duplicate display names inside the same workspace.
- `UQ`: `(id, organization_id)` — composite unique key supporting tenant-safe composite foreign keys from `cloud_resources`.

---

### 4.5 `business_projects`
Represents an organization's internal business initiatives, products, teams, or cost centers (for example, `"Customer Portal"`, `"Checkout API"`, or `"ML Pipeline"`).

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY` | Surrogate internal project identifier (`uuid.uuid4` default) |
| `organization_id` | `UUID` | `NOT NULL`, `FK -> organizations.id` (`ON DELETE CASCADE`) | Owning workspace |
| `name` | `VARCHAR(255)` | `NOT NULL` | Internal project or product name |
| `code` | `VARCHAR(64)` | `NULL` | Optional short cost-center or tracking code (e.g., `PAY-01`) |
| `description` | `TEXT` | `NULL` | Optional summary of the project's purpose or owning team |
| `monthly_budget_amount` | `NUMERIC(14, 2)` | `NULL`, `CHECK (monthly_budget_amount >= 0)` | Optional monthly budget target in the specified currency |
| `budget_currency` | `CHAR(3)` | `NULL` | Optional ISO 4217 currency code (e.g., `USD`, `INR`) |
| `is_active` | `BOOLEAN` | `NOT NULL`, `DEFAULT true` | Soft-archive flag for retired projects (`is_active = false`) |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT now()` | Record creation timestamp (UTC) |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT now()` | Last update timestamp (UTC; SQLAlchemy `onupdate`) |

**Key Constraints & Indexes:**
- `PK`: `(id)`
- `UQ`: `(organization_id, name)` — project names must be unique per organization, while separate companies can reuse common names like `"Backend API"`.
- `UQ (partial)`: `(organization_id, code) WHERE code IS NOT NULL` — enforces unique internal codes when provided.
- `UQ`: `(id, organization_id)` — composite unique key supporting tenant-safe composite foreign keys from `cloud_resources`.
- `CHECK`: `(monthly_budget_amount IS NULL AND budget_currency IS NULL) OR (monthly_budget_amount IS NOT NULL AND budget_currency IS NOT NULL)` — ensures a budget amount always has an associated currency, while allowing both fields to be `NULL` when no budget is configured.
- `CHECK`: `budget_currency IS NULL OR budget_currency ~ '^[A-Z]{3}$'` — validates uppercase 3-letter ISO 4217 currency format when set.

---

### 4.6 `cloud_resources`
Represents individual cloud infrastructure resources (VMs, databases, storage buckets, load balancers, etc.) belonging to a `cloud_account` and optionally mapped to at most one `business_project`.

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY` | Surrogate internal resource identifier (`uuid.uuid4` default) |
| `organization_id` | `UUID` | `NOT NULL`, `FK -> organizations.id` (`ON DELETE CASCADE`) | Owning workspace (for direct tenant isolation) |
| `cloud_account_id` | `UUID` | `NOT NULL` | Cloud account hosting this resource (via composite FK below) |
| `business_project_id` | `UUID` | `NULL` | Optional internal business project mapping (via composite FK below) |
| `provider_resource_id` | `VARCHAR(512)` | `NOT NULL` | Cloud-native resource ID (e.g., AWS ARN / `i-0abc123`, Azure Resource ID, GCP self-link) |
| `resource_name` | `VARCHAR(255)` | `NULL` | Human-readable resource name from cloud tags or CSV |
| `resource_type` | `VARCHAR(100)` | `NOT NULL` | Normalized category (e.g., `compute_instance`, `managed_db`, `object_storage`) |
| `provider_service` | `VARCHAR(100)` | `NULL` | Provider-specific service name (e.g., `EC2`, `RDS`, `Compute Engine`) |
| `region` | `VARCHAR(100)` | `NULL` | Cloud region or location (e.g., `us-east-1`, `eastus`) |
| `status` | `VARCHAR(50)` | `NOT NULL`, `DEFAULT 'unknown'` | Normalized or provider lifecycle state (no fixed DB `CHECK` constraint) |
| `tags` | `JSONB` | `NOT NULL`, `DEFAULT '{}'` | Flexible key-value tags/labels imported from CSV or cloud APIs |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT now()` | Record creation timestamp (UTC) |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT now()` | Last update timestamp (UTC; SQLAlchemy `onupdate`) |

**Key Constraints & Indexes:**
- `PK`: `(id)`
- `UQ`: `(cloud_account_id, provider_resource_id)` — prevents duplicate rows when re-ingesting standardized CSVs for the same cloud account.
- **Tenant-Safe Composite Foreign Keys:**
  - `FOREIGN KEY (cloud_account_id, organization_id) REFERENCES cloud_accounts (id, organization_id) ON DELETE CASCADE`
  - `FOREIGN KEY (business_project_id, organization_id) REFERENCES business_projects (id, organization_id) ON DELETE RESTRICT` — preserves tenant integrity and prevents deleting a project while resources are still assigned to it; projects should normally be archived (`is_active = false`), or associated resources must be explicitly unassigned (`business_project_id = NULL`) by application logic prior to permanent deletion.
- `INDEX`: `(organization_id, cloud_account_id)` and `(organization_id, business_project_id)` for fast tenant-scoped queries.

---

## 5. Key Design Decisions Explained

### 5.1 Tenant-Safe Composite Foreign Keys & Business Project Deletion
To guarantee organization-level data isolation at the database layer, `cloud_resources` uses composite foreign keys paired with `(id, organization_id)` unique keys on `cloud_accounts` and `business_projects`:
- PostgreSQL's default `MATCH SIMPLE` rule means that when `business_project_id` is `NULL`, the composite foreign key `(business_project_id, organization_id)` is satisfied without requiring a matching `business_projects` row. When `business_project_id` is non-null, PostgreSQL enforces that the referenced `business_project` belongs to the **same `organization_id`** as the resource.
- **Why `ON DELETE RESTRICT` is used for `business_projects`:** Because `cloud_resources.organization_id` is `NOT NULL`, a standard composite set-null action would attempt to nullify *both* `business_project_id` and `organization_id` and fail with a `NOT NULL` constraint violation. Using `ON DELETE RESTRICT` preserves tenant-safe composite foreign key protection with standard SQLAlchemy/Alembic foreign key DDL.
- **Project Archival & Deletion Workflow:** Business projects should normally be soft-archived by setting `is_active = false` so historical cost attribution stays intact. If permanent deletion is ever required, application logic must explicitly unassign all associated `cloud_resources` (`business_project_id = NULL`) before deleting the `business_project`, keeping every resource's `organization_id` and `cloud_account_id` intact.

### 5.2 Separating Cloud Account Identity from Business Project Identity
Cloud providers organize infrastructure around billing and security boundaries (AWS Accounts, Azure Subscriptions, GCP Projects), whereas startups organize work around products, teams, or customers (`business_projects`). Keeping them separate supports:
1. **Shared cloud accounts:** One AWS account can host resources belonging to multiple internal products.
2. **Multi-cloud or multi-environment projects:** One business project can span staging and production cloud accounts or multiple cloud providers.
3. **Unmapped resources:** Newly ingested CSV rows can be stored even before resources are mapped to a business project (`business_project_id IS NULL`), surfacing unallocated cloud spend clearly.

### 5.3 Resource Lifecycle Status vs. Optimization Classifications
`cloud_resources.status` stores the resource's operational lifecycle state. It uses `VARCHAR(50)`, `NOT NULL`, `DEFAULT 'unknown'`, without a fixed database `CHECK` constraint because lifecycle states differ across cloud providers and resource types. The ingestion and normalization layer will map provider-specific states into a consistent internal representation where appropriate. Optimization classifications such as `idle`, `underutilized`, and `overprovisioned` are separate analytical findings and must not be stored as lifecycle statuses. Resource tags remain labels. Preserving raw provider-specific metadata can be considered through a dedicated metadata field in a future schema extension.

### 5.4 Real Cloud Account Identity vs. Simulated Execution
`cloud_accounts` intentionally omits an `is_simulated` flag. A real AWS, Azure, or GCP account can be analyzed using standardized CSV imports without changing its identity as a real cloud account. Simulated execution—such as previewing or dry-running approved optimization actions before live cloud APIs are connected—is a property of the future **optimization execution workflow**, not of `cloud_accounts`.

### 5.5 Currency-Aware Budgets
Startups operate globally and receive cloud bills or plan budgets in different currencies (such as `USD` or `INR`). Replacing a USD-only column with nullable `monthly_budget_amount` (`NUMERIC(14, 2)`) and `budget_currency` (`CHAR(3)` ISO 4217 code) keeps project budgeting currency-explicit while allowing projects without a configured budget to leave both fields `NULL`.

### 5.6 Multi-Provider Readiness & No Stored Credentials
- `cloud_accounts` and `cloud_resources` model AWS, Azure, and GCP uniformly using `provider` (`aws`, `azure`, `gcp`), `provider_account_id`, `provider_resource_id`, normalized `resource_type`, `provider_service`, and `tags` (`JSONB`).
- No IAM secret keys, client secrets, or service-account JSON credentials are stored in these tables; future live cloud integrations will use cross-account roles or encrypted secret references.

### 5.7 Multi-Owner Organizations & Email Normalization
- Allowing multiple `owner` memberships per organization avoids single-point-of-failure administration, with application logic enforcing that the last owner cannot be removed or downgraded.
- Application logic normalizes email addresses by trimming whitespace and converting to lowercase before storing or querying `users.email`. The initial version relies on the standard `UNIQUE (email)` constraint, deferring a functional unique index on `LOWER(email)` unless future requirements justify it.

### 5.8 Python-Side UUID Generation & `updated_at` Maintenance
- **UUID Generation (`uuid.uuid4`):** All six entities generate primary key UUIDs on the Python/application side using `default=uuid.uuid4` in SQLAlchemy when new records are created, keeping ID generation simple, database-portable, and immediately available in ORM objects before flush/commit.
- **`updated_at` Refresh (`onupdate`):** All six entities use SQLAlchemy's `onupdate` hook to refresh `updated_at` automatically during ORM updates. Any direct SQL `UPDATE` queries executed outside the SQLAlchemy ORM must explicitly set `updated_at` so timestamps stay accurate.

---

## 6. Confirmed Architecture & Implementation Decisions

All initial schema and implementation decisions are finalized for the first version of CloudCost AI:

1. **Primary Keys & UUID Generation:** All six tables use UUID primary keys. UUID values are generated on the Python/application side using `uuid.uuid4` as the SQLAlchemy column default.

2. **Enum-Like Fields & Resource Status:** Membership roles and cloud provider values use `VARCHAR` columns with database `CHECK` constraints. Valid membership roles are `owner`, `admin`, and `member`. Valid cloud providers are `aws`, `azure`, and `gcp`. The `cloud_resources.status` column uses `VARCHAR(50) NOT NULL DEFAULT 'unknown'` without a fixed database `CHECK` constraint, allowing provider-specific lifecycle states to be normalized during ingestion. Optimization classifications remain separate from resource lifecycle status.

3. **Supported Cloud Providers:** The initial version supports AWS, Azure, and GCP only.

4. **Authentication Readiness:** The `users.password_hash` column is `NOT NULL` to support initial email/password authentication.

5. **Email Uniqueness:** Application logic must trim whitespace and convert email addresses to lowercase before storing or querying them. The initial version uses the standard `UNIQUE` constraint on `users.email`. A functional unique index on `LOWER(email)` is deferred unless future requirements justify it.

6. **Tenant Integrity:** Composite unique keys `(id, organization_id)` on `cloud_accounts` and `business_projects` are paired with composite foreign keys on `cloud_resources` to enforce tenant-safe relationships.

7. **Business Project Deletion:** The composite foreign key from `cloud_resources` to `business_projects` uses `ON DELETE RESTRICT`. Projects should normally be archived using `is_active = false`. Before permanent deletion, associated resources must be explicitly unassigned by setting `business_project_id = NULL`.

8. **Resource-to-Project Cardinality:** Each cloud resource can belong to at most one business project. The `business_project_id` column remains nullable so resources can exist without a project assignment.

9. **Timestamp Maintenance:** SQLAlchemy's `onupdate` mechanism refreshes `updated_at` during ORM updates. Direct SQL updates executed outside the ORM must explicitly maintain `updated_at`.

## 7. Implementation Readiness

The initial six-entity schema is ready for SQLAlchemy model implementation, subject to normal code review and migration validation.

When implementing the model and service layers, enforce these four operational rules in application code:
1. **Business Project Archival/Deletion:** Archive projects with `is_active = false`; if hard deletion is ever exposed, explicitly set `business_project_id = NULL` on all linked `cloud_resources` beforehand so `ON DELETE RESTRICT` succeeds cleanly.
2. **Email Normalization:** Always trim and lowercase `email` in auth/user services before writing or querying `users`.
3. **Final Owner Protection:** Block any membership removal or role downgrade that would leave an organization with zero `owner` records.
4. **Direct SQL Updates:** Ensure any future bulk or raw SQL `UPDATE` statements bypassing the ORM explicitly update `updated_at`.
