# E-Commerce Customer & Sales Analytics

Public interactive web application embedding the **E-Commerce Customer & Sales Analytics** Databricks AI/BI dashboard via **Databricks external-user embedding** on **Vercel** — allowing visitors to explore all 5 dashboard pages and global filters without a Databricks account.

## 1. Project Overview

This application serves as a secure public frontend and server-side token broker for a published Databricks AI/BI (Lakeview) dashboard (`01f1ed8f12c81166b9350ca92939fa2d`). Rather than rebuilding charts in custom frontend code or using static screenshots, the Databricks published dashboard remains the single source of truth and analytics engine.

## 2. Business Problem

E-commerce stakeholders and portfolio reviewers need interactive access to executive KPIs, revenue trends, category performance, customer retention, and delivery SLAs without requiring individual Databricks workspace seats or exposing workspace credentials.

## 3. Architecture

```text
Browser (Public Visitor - No Databricks Account)
   |
   | HTTPS
   v
Vercel Next.js Application (App Router)
   |
   | GET /api/dashboard-token (same-origin)
   v
Vercel Server-Side Route (/app/api/dashboard-token/route.ts)
   |
   | 1. POST /oidc/v1/token (OAuth client_credentials)
   | 2. GET  /api/2.0/lakeview/dashboards/{id}/published/tokeninfo
   | 3. POST /oidc/v1/token (authorization_details exchange)
   v
Short-Lived Viewer-Scoped Dashboard Token
   |
   | @databricks/aibi-client (DatabricksDashboard)
   v
Published Databricks AI/BI Dashboard (5 Pages + Global Filters)
```

## 4. End-to-End Repository Structure

```text
├── databricks/
│   ├── notebooks/
│   │   ├── 01_ingest_bronze.py           # Auto Loader CSV -> Bronze Delta + ops.pipeline_run_log
│   │   ├── 02_transform_silver.py        # Schema casting, DQ flags, dedup, quarantine & reconciliation
│   │   └── 03_aggregate_gold.py          # Reference pointer to Gold SQL build
│   └── sql/
│       ├── 01_setup_unity_catalog.sql    # Catalog, schemas, landing volume, ops & quarantine DDL
│       ├── 02_build_gold_layer.sql       # Gold star schema & analytics marts DDL + ETL
│       ├── 03_validation_and_dq_checks.sql # Cross-layer DQ & revenue reconciliation queries
│       ├── 04_dashboard_queries.sql      # KPI & chart SQL powering the AI/BI dashboard
│       └── 05_grants_service_principal.sql # Unity Catalog USE CATALOG & SELECT grants
├── app/
│   ├── api/dashboard-token/route.ts      # Server-side OAuth -> /tokeninfo -> scoped OIDC token
│   ├── dashboard/page.tsx                # Focused full-screen dashboard route
│   └── page.tsx                          # Public analytics overview
├── components/
│   ├── Dashboard.tsx                     # @databricks/aibi-client wrapper + token refresh
│   └── ThemeContext.tsx                  # Light/dark theme state & toggle
└── lib/
    └── databricks.ts                     # Databricks OAuth & Lakeview token exchange client
```

## 5. Bronze / Silver / Gold Architecture

- **Bronze (`01_ingest_bronze.py`):** Ingests 5 Olist e-commerce CSV datasets (`orders`, `order_items`, `customers`, `payments`, `products`) from `/Volumes/ecommerce_catalog/bronze/landing/` using Databricks Auto Loader (`cloudFiles`, `trigger(availableNow=True)`) with `_rescued_data`, `_ingest_timestamp`, `_source_filename`, and run auditing in `ecommerce_catalog.ops.pipeline_run_log`.
- **Silver (`02_transform_silver.py`):** Applies explicit schema casting, data quality profiling, business rule checks, `dq_is_valid`/`is_cancelled`/`is_delivered` flags, deterministic natural-key deduplication, orphan order-item filtering, quarantine persistence (`ecommerce_catalog.silver.quarantine_records`), and row-count reconciliation (`ecommerce_catalog.ops.dq_metrics`).
- **Gold (`02_build_gold_layer.sql`):** Builds the star schema (`dim_date`, `dim_customers`, `dim_products`, `fact_order_sales`) and 4 pre-aggregated analytics marts powering Databricks SQL and AI/BI visuals.

## 6. Gold Data Model

Required Unity Catalog Gold objects (`ecommerce_catalog.gold`):

- `ecommerce_catalog.gold.dim_date`
- `ecommerce_catalog.gold.dim_customers`
- `ecommerce_catalog.gold.dim_products`
- `ecommerce_catalog.gold.fact_order_sales`
- `ecommerce_catalog.gold.gold_daily_sales_summary`
- `ecommerce_catalog.gold.gold_category_performance`
- `ecommerce_catalog.gold.gold_customer_retention`
- `ecommerce_catalog.gold.gold_delivery_efficiency`

## 7. Dashboard Pages & Visuals

All 5 published Databricks AI/BI dashboard pages and 3 global filters (**Date Range**, **Customer State**, **Product Category**) are preserved:

1. **Executive Overview** — 6 executive KPI cards
2. **Sales Performance** — Revenue Trend, Orders Trend, AOV Trend
3. **Product & Category** — Category Revenue, Category Units, Category Freight
4. **Customer Analytics** — Customer Retention, Customer Order Distribution
5. **Delivery Performance** — Average Delivery Lag, Monthly On-Time Delivery %, State-wise On-Time Delivery %, State-wise Average Delivery Lag

## 8. KPI Definitions

- **Total Revenue:** `13,496,408.43` — Sum of net order item revenue across completed orders.
- **Total Orders:** `98,205` — Distinct count of valid orders.
- **Total Customers:** `95,560` — Distinct count of purchasing customers.
- **Average Order Value (AOV):** `137.43` — Total Revenue divided by Total Orders.
- **Total Units Sold:** `112,650` — Total quantity of units across all order line items.
- **On-Time Delivery:** `93.23%` — Percentage of delivered orders arriving on or before the estimated delivery date.

## 9. Technology Stack

- **Analytics & Lakehouse:** Databricks, Delta Lake, Unity Catalog, Databricks SQL, Databricks AI/BI
- **Cloud:** Microsoft Azure
- **Data Engineering:** Python, SQL
- **Web Application:** Next.js (App Router), React, TypeScript, `@databricks/aibi-client`
- **Hosting:** Vercel

## 10. Databricks External Embedding Architecture

1. A dedicated Databricks **Service Principal** (`ecommerce-dashboard-public`) is granted `CAN RUN` on the published dashboard and `SELECT` on only the required `ecommerce_catalog.gold.*` tables plus SQL Warehouse `CAN USE`.
2. The dashboard is published with **Individual data permissions**.
3. The Vercel server route (`GET /api/dashboard-token`) exchanges the Service Principal OAuth credentials for a broad token, calls `/api/2.0/lakeview/dashboards/{dashboard_id}/published/tokeninfo` with a non-PII `external_viewer_id`, and exchanges `authorization_details` at `/oidc/v1/token` for a short-lived, dashboard-scoped token.
4. `@databricks/aibi-client` renders the interactive dashboard in the browser and uses `getNewToken` to refresh expired tokens seamlessly.

## 11. Environment Variables & Vercel Deployment

| Variable | Scope | Description |
| --- | --- | --- |
| `DATABRICKS_INSTANCE_URL` | Server-only | Databricks workspace URL (`https://dbc-d16b1304-1bb6.cloud.databricks.com`) |
| `DATABRICKS_WORKSPACE_ID` | Server-only | Databricks workspace ID |
| `DATABRICKS_DASHBOARD_ID` | Server-only | Published AI/BI dashboard ID |
| `DATABRICKS_SP_CLIENT_ID` | Server-only | Service Principal Application ID (`ecommerce-dashboard-public`) |
| `DATABRICKS_SP_CLIENT_SECRET` | Server-only | Service Principal OAuth secret (never prefix with `NEXT_PUBLIC_`) |

### Local Setup

1. Copy `.env.example` to `.env.local` and fill in `DATABRICKS_SP_CLIENT_ID` and `DATABRICKS_SP_CLIENT_SECRET`.
2. Install dependencies: `npm install`
3. Start the dev server: `npm run dev`
4. Open `http://localhost:3000` or `http://localhost:3000/dashboard`.

### Vercel Deployment

1. Push this repository to GitHub.
2. Import the repository in Vercel.
3. Configure the 5 server-only Environment Variables above in **Vercel Project -> Settings -> Environment Variables**.
4. Deploy/redeploy to Production.
5. In Databricks Workspace Admin settings, set embedding policy to **Allow approved domains** and add `https://<your-project>.vercel.app`.
6. Ensure the dashboard is republished **without embedded credentials** (**Individual data permissions**) so external-user embedding uses the Service Principal's `SELECT` privileges.

## 12. Security Approach

- **No browser secrets:** `DATABRICKS_SP_CLIENT_ID` and `DATABRICKS_SP_CLIENT_SECRET` are strictly server-side (never prefixed with `NEXT_PUBLIC_`).
- **Shared short-lived scoped token:** `/api/dashboard-token` returns a downscoped OIDC dashboard token (cached briefly on the server and shared across visitors) with `Cache-Control: no-store`.
- **Origin check:** `/api/dashboard-token` checks `Origin` / `Sec-Fetch-Site` headers to block cross-site browser requests only.
- **Non-PII viewer identity:** Generates an anonymous `portfolio-viewer-<uuid>` identifier with zero PII when minting a token.
- **Git hygiene:** `.env`, `.env.local`, and `.env.*.local` are excluded in `.gitignore`.
- **Cold-start note:** On Databricks Free Edition, the SQL Warehouse auto-stops when idle, so the first dashboard load can take 10–30 seconds while compute resumes.

## 13. Data Quality Validation

Gold tables are validated for schema conformance, non-null primary keys, referential integrity between `fact_order_sales` and dimension tables, and reconciliation against source order totals.

## 14. GitHub Repository

`https://github.com/Nandan-k-s-27/ecommerce-customer-sales-analytics`

## 15. Live Demo URL

[https://ecommerce-customer-sales-analytics.vercel.app/](https://ecommerce-customer-sales-analytics.vercel.app/)

## 16. License

This project is licensed under the [MIT License](./LICENSE).
