# System Flow Report
## Job Market Data Warehouse & ETL Pipeline
**Cambodia Academy of Digital Technology (CADT / IDT)**
**Course: Data Engineering | Batch ETL Project**

---

## Executive Summary

This system transforms **~369 MB of raw job-posting CSV files** stored on Google Cloud Storage into three purpose-built analytical Data Marts inside **DuckDB / MotherDuck**, automated daily by **Apache Airflow** running inside **Docker**, and visualized through a **Power BI** dashboard.

The pipeline runs across **6 ordered layers**:

| # | Layer | Technology | Responsibility |
|---|-------|-----------|---------------|
| 1 | Source | Google Cloud Storage | Hosts raw CSVs |
| 2 | Ingestion | Python · `run_pipeline.py` | Connects, configures, executes |
| 3 | Warehouse | DuckDB · SQL Steps 01–02 | Normalized Star Schema |
| 4 | Mart | DuckDB · SQL Steps 03–06 | 3 analytical schemas |
| 5 | Orchestration | Docker · Apache Airflow | Scheduling & containerization |
| 6 | Consumption | Power BI · MotherDuck | Dashboards & reporting |

---

## Layer 1 — Source Layer

### What It Is
Four raw CSV files hosted on **Google Cloud Storage (GCS)**. These are the only data inputs the entire pipeline depends on.

### Files

| File | Size | Rows | Content |
|------|------|------|---------|
| `job_postings_fact.csv` | 256 MB | ~787,000 | One row per job posting with salary, location, date |
| `company_dim.csv` | 42 MB | ~140,000 | Company names, links, thumbnails |
| `skills_job_dim.csv` | 71 MB | ~3,700,000 | Bridge table — which job requires which skill |
| `skills_dim.csv` | 0.01 MB | 256 | Skill names and their category types |

### How Data Enters the System
DuckDB's `read_csv()` function reads these files directly over HTTPS — no manual download required on the first run. `run_pipeline.py` checks for a local `data/raw/` cache before every run. If the cache exists, it substitutes the GCS URL with the local path, making repeat runs approximately 10× faster.

```
First run   → reads from https://storage.googleapis.com/sql_de/...
Repeat runs → reads from data/raw/ (local cache, gitignored)
```

---

## Layer 2 — Ingestion Layer

### What It Is
`run_pipeline.py` is the Python control layer that sits between environment configuration and SQL execution. It handles credentials, connection routing, and step sequencing.

### Responsibilities

**1. Credential Loading**
Reads `DUCKDB_PATH` and `MOTHERDUCK_TOKEN` from the `.env` file using `python-dotenv`. Credentials never appear in source code or Docker images.

**2. Connection Routing**
Decides where to write data based on `DUCKDB_PATH`:

```
DUCKDB_PATH = md:job_market_dw   → connect to MotherDuck cloud
                                    CREATE DATABASE IF NOT EXISTS
                                    USE job_market_dw

DUCKDB_PATH = data/job_market_dw.duckdb  → connect to local file
```

**3. SQL Step Execution**
`run_step(sql_filename)` opens each SQL file and executes it against the active connection. This same function is called by both the CLI runner and each Apache Airflow `PythonOperator` task — one consistent execution path regardless of how the pipeline is triggered.

**4. Local CSV Detection**
Before executing `02_load_schema_dw.sql`, checks if `data/raw/job_postings_fact.csv` exists and rewrites GCS URLs to local paths automatically.

---

## Layer 3 — Warehouse Layer

### What It Is
The central **Star Schema** in DuckDB's `main` schema. This is the single source of truth — all three Data Marts are built from these four tables and nothing else.

### Step 01 — Schema Definition (`01_create_tables_dw.sql`)

Drops all existing tables in foreign-key-safe reverse order, then recreates them in forward order:

**Drop order (reverse FK dependency):**
```
skills_job_dim → job_postings_fact → skills_dim → company_dim
```

**Create order (forward FK dependency):**
```
company_dim → skills_dim → job_postings_fact → skills_job_dim
```

This guarantees a clean, idempotent rebuild on every pipeline run.

**Resulting schema:**

| Table | Primary Key | Foreign Keys | Purpose |
|-------|------------|-------------|---------|
| `company_dim` | `company_id` | — | Company reference dimension |
| `skills_dim` | `skill_id` | — | Skill reference dimension |
| `job_postings_fact` | `job_id` | `company_id → company_dim` | Central fact table |
| `skills_job_dim` | `(skill_id, job_id)` | Both FKs | Bridge / junction table |

### Step 02 — Data Load (`02_load_schema_dw.sql`)

Loads each table from CSV in FK-safe order. Each `INSERT INTO ... SELECT FROM read_csv(...)` call streams data directly from GCS (or local cache) into DuckDB.

**Load order:**
```
1. company_dim       (~140K rows)   — dimension, no dependencies
2. skills_dim        (256 rows)     — dimension, WHERE skills IS NOT NULL filters nulls
3. job_postings_fact (~787K rows)   — fact, requires company_dim to exist
4. skills_job_dim    (~3.7M rows)   — bridge, requires both fact and skill dim
```

Step 02 ends with a **row-count audit query** using `UNION ALL` across all four tables. This is the first verification checkpoint — any load failure shows as a mismatch here.

---

## Layer 4 — Mart Layer

Three separate DuckDB schemas are built on top of the warehouse. Each solves a specific analytical problem.

---

### Mart A — `flat_mart` (Step 03)

**Problem it solves:** Joining job postings to skills creates duplicate rows that corrupt aggregate calculations. A job with 5 skills appears 5 times, so `AVG(salary)` counts that salary 5 times instead of once.

**Transformation:** Four-table LEFT JOIN followed by `ARRAY_AGG(STRUCT_PACK(...))` and `GROUP BY ALL`. This collapses all skill rows for a single job back into one row with a nested array column.

```
Input:  787K × up to 20 skill rows = millions of duplicate job rows
Output: 787K rows — exactly 1 per job, identical grain to job_postings_fact
```

**Output column of note:**
```sql
skills_and_types STRUCT(type VARCHAR, name VARCHAR)[]
-- Example value: [{type:'programming', name:'python'}, {type:'cloud', name:'aws'}]
```

**Result for Power BI:** Zero joins needed. Every KPI card query runs against a single flat table with accurate, non-inflated numbers.

---

### Mart B — `skills_mart` (Step 04)

**Problem it solves:** Analysts need to track how demand for specific skills changes month over month, broken down by job category. Calculating this from raw tables on every dashboard refresh is too slow.

**Transformation:** Three-stage build:

1. **`dim_skill`** — direct copy of `skills_dim` (256 rows)
2. **`dim_date_month`** — `DATE_TRUNC('month', job_posted_date)` extracts one row per distinct calendar month, with `year`, `month`, `quarter`, `quarter_name`, and `year_quarter` columns
3. **`fact_skill_demand_monthly`** — a CTE converts boolean columns (`job_work_from_home`, `job_health_insurance`, `job_no_degree_mention`) into `0/1` integers, then aggregates by `(skill_id, month_start_date, job_title_short)`:

```
postings_count                   = COUNT(*)
remote_postings_count            = SUM(is_remote)
health_insurance_postings_count  = SUM(has_health_insurance)
no_degree_mention_count          = SUM(no_degree_mention)
```

All four measures are **additive** — Power BI can safely `SUM` them across any combination of dimensions without double-counting.

**Grain:** One row per unique combination of skill × calendar month × job title category.

---

### Mart C — `priority_mart` (Steps 05 & 06)

**Problem it solves:** When business hiring priorities change, there must be a way to update only affected rows without rebuilding the entire warehouse.

**Two-step build:**

**Step 05 — Initial Snapshot**
Seeds `priority_roles` with three hardcoded business targets and their priority levels, then `INNER JOIN`s to `job_postings_fact` to populate `priority_jobs_snapshot` with all matching job rows, stamped with `CURRENT_TIMESTAMP`.

```
priority_roles seed:
  (1, 'Data Engineer',        priority 2)
  (2, 'Senior Data Engineer', priority 1)
  (3, 'Software Engineer',    priority 3)
```

**Step 06 — Incremental MERGE INTO Update**
Simulates a business priority change without rebuilding:

1. `UPDATE priority_roles` — promotes "Data Engineer" from priority 2 → 1
2. `INSERT ... ON CONFLICT DO UPDATE` — upserts "Data Scientist" as a new priority role
3. Rebuilds `src_priority_jobs` as a fresh temp table reflecting the updated roles
4. Runs `MERGE INTO priority_jobs_snapshot` with three branches:

| Branch | Condition | Action |
|--------|-----------|--------|
| `WHEN MATCHED AND priority_lvl IS DISTINCT FROM src.priority_lvl` | Row exists, priority changed | UPDATE priority_lvl + updated_at |
| `WHEN NOT MATCHED` | Row in source but not in target | INSERT new Data Scientist rows |
| `WHEN NOT MATCHED BY SOURCE` | Row in target but not in source | DELETE removed role rows |

**Result:** One atomic SQL statement handles all three change types. The snapshot is current in milliseconds with no downtime and no full reload.

---

## Layer 5 — Orchestration Layer

### Docker

**What it does:** Packages the exact execution environment — Python 3.12, DuckDB, `python-dotenv` — into a Linux container so the pipeline runs identically on every machine.

**Key configuration decisions:**

| Decision | Detail |
|----------|--------|
| Base image | `python:3.12-slim` — minimal footprint |
| Credentials | Injected via `env_file: .env` at runtime, never baked into the image |
| Data volume | `./data:/app/data` — raw CSVs and local `.duckdb` file persist on the host |
| Exit behavior | `--exit-code-from etl` — `docker compose up` exits as soon as the ETL container finishes |

**Why it matters:** Eliminates "works on my machine" failures. Any teammate running `docker compose up --build` gets the exact same result.

### Apache Airflow

**What it does:** Schedules the pipeline to run every day at midnight, enforces task dependency order, retries failed tasks, and provides a web UI at `http://localhost:8080` for monitoring.

**DAG: `job_market_dw_marts`**

| Setting | Value |
|---------|-------|
| Schedule | `@daily` (midnight every day) |
| Catchup | `False` (no backfill of missed days) |
| Retries | 1 per task |
| Retry delay | 2 minutes |
| Executor | `LocalExecutor` |

**Task chain (strict sequential dependency):**

```
T1: 01_create_tables_dw
        ↓
T2: 02_load_schema_dw
        ↓
T3: 03_create_flat_mart
        ↓
T4: 04_create_skills_mart
        ↓
T5: 05_create_priority_mart
        ↓
T6: 06_update_priority_mart
        ↓
T7: 07_export_powerbi_parquet
```

Each task calls `run_step(sql_filename)` from `run_pipeline.py`. If any task fails both its initial run and its one retry, all downstream tasks are skipped and the failure is flagged in the UI.

**Why sequential matters:** Each step depends on the previous one's output. `flat_mart` cannot be built until `job_postings_fact` is loaded (Step 02). `MERGE INTO` cannot run until the initial snapshot exists (Step 05). The DAG dependency chain enforces this automatically.

---

## Layer 6 — Consumption Layer

### What It Is
**Power BI Desktop** connects directly to MotherDuck (`md:job_market_dw`) and queries the three mart schemas. Because the marts are pre-aggregated and pre-joined, every dashboard visual runs against a single table with no runtime joins.

### Mart → Visual Mapping

| Mart Table | Powers These Visuals |
|-----------|---------------------|
| `flat_mart.job_postings` | KPI: Total mentions, Remote mentions, Health insurance mentions, Avg salary |
| `skills_mart.fact_skill_demand_monthly` | Bar: Top 10 skills · Line: Monthly demand trend |
| `skills_mart.dim_skill` | Donut: Skill type breakdown (programming / cloud / analyst) |
| `skills_mart.dim_date_month` | Slicer: Quarter filter |
| `priority_mart.priority_jobs_snapshot` | Column: Priority jobs by company · Bar: Priority salary |

### Slicers
Two cross-filter slicers control all visuals simultaneously:
- **Role slicer** — filters by `job_title_short`
- **Quarter slicer** — filters by `year_quarter` from `dim_date_month`

### Why This Architecture Keeps Power BI Fast
Raw data has 3.7 million rows in `skills_job_dim` alone. If Power BI queried raw tables and joined at render time, every visual refresh would be slow and return inflated numbers. The mart layer pre-computes everything — Power BI only reads summarized, aggregated rows that fit its analytical grain exactly.

---

## End-to-End System Flow Summary

```
GCS Raw CSVs (369 MB)
        │
        ▼
run_pipeline.py (.env → DuckDB/MotherDuck connection)
        │
        ▼
Step 01: DROP + CREATE Star Schema tables (main)
        │
        ▼
Step 02: read_csv → INSERT dimensions → facts → bridge + audit
        │
        ▼
        ├──► Step 03: flat_mart    (ARRAY_AGG, 787K rows, 1 per job)
        │
        ├──► Step 04: skills_mart  (monthly aggregates, additive counts)
        │
        └──► Step 05 → 06: priority_mart (seed → MERGE INTO incremental)
                    │
                    ▼
           MotherDuck Cloud (md:job_market_dw)
                    │
                    ▼
           Power BI Dashboard
           (KPIs · Bar · Line · Donut · Column · Slicers)

─────────────────────────────────────────────────────────
Scheduled daily by Airflow  ·  Containerized by Docker
─────────────────────────────────────────────────────────
```

---

## Key Design Decisions & Rationale

| Decision | Rationale |
|----------|-----------|
| Star Schema for the warehouse | Industry-standard dimensional model — fast joins, easy for BI tools, enforces referential integrity |
| Load dimensions before facts | Foreign key constraints require referenced rows to exist first |
| `ARRAY_AGG + STRUCT_PACK` in flat_mart | Collapses skill rows to prevent duplicate job rows and salary inflation |
| Additive integer counts in skills_mart | Power BI can safely `SUM` across any dimension without double-counting |
| `MERGE INTO` instead of DELETE + INSERT | Atomic, three-way incremental update with no downtime and no full reload |
| Docker for containerization | Eliminates environment differences across machines and operating systems |
| Airflow for scheduling | Dependency enforcement, automatic retries, web UI monitoring — more reliable than cron |
| MotherDuck for cloud storage | Shared DuckDB cloud database accessible to all teammates and Power BI without managing infrastructure |
