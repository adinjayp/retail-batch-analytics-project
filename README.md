# Batch Data Pipeline — dbt + PostgreSQL + Databricks + Airflow

A fully containerized batch ELT pipeline that ingests flat files, transforms data through a medallion architecture, and serves analytics-ready tables on Databricks.

## Architecture
```
CSV / Excel / TSV files
  │
  ▼  File Watcher (Docker container, auto-detects new files)
  │
  ▼  PostgreSQL (raw tables, file tracking with SHA256 dedup)
  │
  ▼  Airflow DAG (every 6 hours, fully orchestrated)
     │
     ├── Export raw data → seed CSVs
     ├── dbt seed → Databricks
     ├── dbt run staging (clean, cast, validate)
     ├── dbt run intermediate / Silver (join, enrich)
     ├── dbt run marts / Gold (dimensions, facts)
     ├── dbt test (between each layer)
     └── dbt docs generate
  │
  ▼  Databricks Lakehouse
     ├── raw (seed tables)
     ├── staging (cleaned)
     ├── silver (enriched: orders + customers + products)
     └── gold (dim_customers, dim_products, fct_daily_revenue)
```

## Tech Stack

| Tool | Role |
|------|------|
| **PostgreSQL** | Raw data ingestion, file load tracking |
| **dbt Core** | Transformations, testing, documentation |
| **Databricks** | Lakehouse warehouse (medallion architecture) |
| **Apache Airflow** | Pipeline orchestration |
| **Docker Compose** | Infrastructure (4 containers) |
| **Python** | File watcher, data loader, seed export |

## Project Structure
```
batch-pipeline/
├── docker-compose.yml              # 4 services: postgres, airflow (x2), file-watcher
├── docker/
│   ├── Dockerfile.airflow          # Airflow + dbt-core + dbt-databricks
│   └── Dockerfile.watcher          # Python file watcher
├── scripts/
│   ├── init_postgres.sql           # PostgreSQL schemas + raw tables
│   ├── file_watcher.py             # Auto-detects and loads new files
│   ├── file_loader.py              # Bulk loads CSV/Excel into PostgreSQL
│   ├── export_seeds.py             # Exports raw tables → dbt seed CSVs
│   └── generate_sample_data.py     # Creates test data
├── airflow/
│   └── dags/
│       └── batch_pipeline_dag.py   # Full orchestration DAG
├── dbt_pipeline/
│   ├── dbt_project.yml
│   ├── packages.yml
│   ├── models/
│   │   ├── staging/                # Clean, cast, validate (Databricks)
│   │   ├── intermediate/           # Silver: joins + enrichment
│   │   └── marts/
│   │       ├── core/               # dim_customers, dim_products
│   │       └── finance/            # fct_daily_revenue
│   ├── macros/                     # Schema naming, custom tests
│   ├── seeds/                      # Raw data exported from PostgreSQL
│   └── tests/                      # Custom data quality tests
├── dbt_profiles/
│   └── profiles.yml                # Databricks connection (for Docker)
├── config/
├── data/
│   ├── landing/                    # Drop files here → auto-ingested
│   ├── archive/
│   └── error/
└── .env.example
```

## dbt Model Lineage
```
Seeds (raw)              Staging                  Silver                    Gold
──────────               ──────────               ──────────                ──────────
raw_orders          ──▶  stg_orders          ──┐
raw_customers       ──▶  stg_customers       ──┼─▶  int_orders_enriched  ─┬─▶  dim_customers
raw_products        ──▶  stg_products        ──┤                          ├─▶  fct_daily_revenue
raw_order_items     ──▶  stg_order_items     ──┼─▶  int_product_performance─▶  dim_products
```

## Quick Start

### Prerequisites
- Docker Desktop with WSL integration
- Python 3.12
- Databricks account (free tier works)

### 1. Clone and configure
```bash
git clone https://github.com/YOUR_USERNAME/retail-batch-analytics-project.git
cd batch-pipeline
cp .env.example .env
# Edit .env with your Databricks credentials
```

### 2. Start the infrastructure
```bash
docker compose build
docker compose run --rm airflow-init
docker compose up -d
```

### 3. Generate and load sample data
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install psycopg2-binary pandas openpyxl watchdog
python scripts/generate_sample_data.py
```

The file watcher container auto-loads CSVs from `data/landing/` into PostgreSQL.

### 4. Run the pipeline

Open Airflow at http://localhost:8080 (admin/admin):
1. Add PostgreSQL connection (Admin → Connections): host=`postgres`, db=`batch_pipeline`, user=`pipeline_user`, pass=`pipeline_pass`
2. Toggle `batch_pipeline` DAG ON
3. Trigger the DAG

### 5. Verify in Databricks
```sql
SELECT customer_segment, count(*), round(avg(lifetime_revenue), 2)
FROM workspace.gold.dim_customers
GROUP BY customer_segment;
```

## Docker Services

| Container | Port | Purpose |
|-----------|------|---------|
| `batch_postgres` | 5432 | Raw data storage + Airflow metadata |
| `batch_airflow_webserver` | 8080 | Airflow UI |
| `batch_airflow_scheduler` | — | DAG execution |
| `batch_file_watcher` | — | Auto-ingests files from landing zone |

## Airflow DAG

The `batch_pipeline` DAG runs every 6 hours:

1. **check_for_data** — queries `file_load_log` for loaded files
2. **export_seeds** — exports PostgreSQL raw tables to CSV
3. **dbt_seed** — uploads CSVs into Databricks
4. **dbt staging** → test (clean + validate)
5. **dbt intermediate** → test (Silver: join + enrich)
6. **dbt marts** → test (Gold: dimensions + facts)
7. **dbt docs generate**

Each layer includes test gates — failures block downstream tasks.

## Key Features

- **Auto-ingestion**: Drop a CSV into `data/landing/` and it's automatically loaded
- **SHA256 dedup**: Same file won't be loaded twice
- **File tracking**: Every load is logged with row counts, status, and timestamps
- **Data quality**: Schema tests, custom assertions, and freshness checks
- **Medallion architecture**: Raw → Staging → Silver → Gold
- **Customer segmentation**: Automatic prospect/new/active/loyal/vip classification
- **Product tiering**: Sales-based niche/standard/popular/bestseller tiers
- **Full lineage**: Track any Gold table row back to the source file

## Environment Variables

| Variable | Description |
|----------|-------------|
| `POSTGRES_USER` | PostgreSQL username |
| `POSTGRES_PASSWORD` | PostgreSQL password |
| `POSTGRES_DB` | PostgreSQL database name |
| `DATABRICKS_HOST` | Databricks workspace hostname |
| `DATABRICKS_HTTP_PATH` | SQL Warehouse HTTP path |
| `DATABRICKS_TOKEN` | Personal access token |

## SCD Type 2 (Slowly Changing Dimensions)

The pipeline tracks historical changes using dbt snapshots. When a customer's city, name, or email changes, a new version is created while preserving the old one.
```sql
-- See all versions of a customer
SELECT customer_id, full_name, city, dbt_valid_from, dbt_valid_to
FROM workspace.snapshots.snp_customers
WHERE customer_id = 'CUST-0001'
ORDER BY dbt_valid_from;

-- Result:
-- CUST-0001 | Alice Smith | Seattle  | 2026-03-07 | 2026-03-08  (old)
-- CUST-0001 | Alice Smith | Portland | 2026-03-08 | null        (current)
```

**Tracked snapshots:**
- `snp_customers` — tracks changes to name, email, city, state, country
- `snp_products` — tracks changes to price, cost, active status, category

## Schema Evolution

- Staging models use explicit column lists (not `SELECT *`) so new source columns don't break the pipeline
- `stg_schema_audit` model tracks the column structure of each raw source table for drift detection
- Raw tables use `VARCHAR` types to accept any data without type casting failures
