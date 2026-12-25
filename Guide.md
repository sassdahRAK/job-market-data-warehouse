# Job Market Data Warehouse — How to Run Guide

> A step-by-step lecture covering every tool in this project and how to run the full pipeline from zero to Power BI dashboard.

---

## Table of Contents

1. [Tools Overview](#1-tools-overview)
2. [Prerequisites — Install Everything First](#2-prerequisites--install-everything-first)
3. [Project Setup](#3-project-setup)
4. [Run Option A — Local DuckDB CLI (Fastest Start)](#4-run-option-a--local-duckdb-cli-fastest-start)
5. [Run Option B — Docker + MotherDuck (Recommended)](#5-run-option-b--docker--motherduck-recommended)
6. [Run Option C — Apache Airflow UI (Scheduled / Team)](#6-run-option-c--apache-airflow-ui-scheduled--team)
7. [What Each SQL Step Does](#7-what-each-sql-step-does)
8. [Verify the Pipeline Worked](#8-verify-the-pipeline-worked)
9. [Connect Power BI](#9-connect-power-bi)
10. [Troubleshooting](#10-troubleshooting)

---

## 1. Tools Overview

This project uses **8 tools**. Understanding what each one does before you run anything will save you hours of confusion.

| # | Tool | Role in This Project | Where You See It |
|---|------|----------------------|-----------------|
| 1 | **DuckDB** | The embedded OLAP SQL database that holds all schemas and runs all queries | Every `.sql` file, `run_pipeline.py`, `build_dw_marts.sql` |
| 2 | **MotherDuck** | Cloud backend for DuckDB — makes the database accessible to teammates and Power BI over the internet | `.env` → `DUCKDB_PATH=md:job_market_dw` |
| 3 | **SQL** | The core ETL language used to create schemas, load data, aggregate facts, and run `MERGE INTO` incremental updates | `01_` through `06_` SQL files |
| 4 | **Python** | Glue layer that reads `.env` credentials, connects to DuckDB/MotherDuck, and executes each SQL file | `run_pipeline.py` |
| 5 | **Docker** | Packages the entire Linux + Python + DuckDB environment into a container so every machine runs identically | `Dockerfile`, `docker-compose.yml` |
| 6 | **Apache Airflow** | Schedules the pipeline to run `@daily`, shows a web UI with task status, and retries failed steps | `Dockerfile.airflow`, `airflow/dags/job_market_dw_dag.py` |
| 7 | **Google Cloud Storage (GCS)** | Hosts the 4 raw source CSV files (~369 MB) that seed the warehouse | `02_load_schema_dw.sql` (GCS URLs) |
| 8 | **Power BI** | Connects to the finished marts in MotherDuck and renders the interactive dashboard | `powerbi/` folder |

### How the Tools Connect

```
GCS (raw CSVs)
      │
      ▼
  DuckDB ◄── SQL files (01-06) ◄── Python (run_pipeline.py) ◄── Docker
      │
      ▼
 MotherDuck (cloud)
      │
      ▼
  Power BI (dashboard)

Apache Airflow schedules Python → SQL daily
```

---

## 2. Prerequisites — Install Everything First

Work through this list **in order** before attempting any run option.

### 2.1 Docker Desktop
Docker runs the pipeline and Airflow without you installing Python or DuckDB manually.

```bash
# Check if already installed
docker --version
docker compose version
```

If not installed: download from [https://www.docker.com/products/docker-desktop](https://www.docker.com/products/docker-desktop) and start the Docker Desktop app.

### 2.2 DuckDB CLI (only needed for Option A — local)

```bash
# macOS via Homebrew
brew install duckdb

# Verify
duckdb --version
```

### 2.3 Python 3.11+ with pip (only needed for Option A — local)

```bash
python3 --version    # must be 3.11 or higher
pip install -r requirements.txt
```

`requirements.txt` installs:
- `duckdb` — the Python DuckDB driver
- `python-dotenv` — reads `.env` credentials

### 2.4 MotherDuck Account (only needed for cloud access)

1. Sign up free at [https://motherduck.com](https://motherduck.com)
2. Go to **Settings → Access Tokens** and copy your token
3. You will paste it into `.env` in the next step

---

## 3. Project Setup

These steps apply to **all three run options**.

### Step 1 — Clone the repository

```bash
git clone <your-repo-url>
cd job-market-data-warehouse
```

### Step 2 — Create the `.env` file

```bash
cp .env.example .env
```

Open `.env` and fill in your values:

```env
# For MotherDuck cloud (recommended):
DUCKDB_PATH=md:job_market_dw
MOTHERDUCK_TOKEN=your_actual_token_here

# OR for local DuckDB file (offline, no account needed):
# DUCKDB_PATH=data/job_market_dw.duckdb
# MOTHERDUCK_TOKEN=
```

> **Never commit `.env` to Git.** It is already listed in `.gitignore`.

### Step 3 — (Optional) Download raw CSVs locally for faster runs

If you want to avoid downloading ~369 MB from GCS on every run, create `data/raw/` and place the CSVs there. `run_pipeline.py` detects them automatically and skips the GCS download.

```bash
mkdir -p data/raw
# Download from GCS manually or let the pipeline pull them on first run
```

---

## 4. Run Option A — Local DuckDB CLI (Fastest Start)

**Use this when:** You want to see results immediately on your laptop with no Docker or MotherDuck account.

**What it does:** Runs all 6 SQL steps sequentially against a local `.duckdb` file.

```bash
# Run the entire pipeline in one command
duckdb data/job_market_dw.duckdb -c ".read build_dw_marts.sql"
```

`build_dw_marts.sql` chains all 6 steps in order using DuckDB's `.read` directive:

```
.read 01_create_tables_dw.sql
.read 02_load_schema_dw.sql
.read 03_create_flat_mart.sql
.read 04_create_skills_mart.sql
.read 05_create_priority_mart.sql
.read 06_update_priority_mart.sql
```

**Expected output:** Row-count audit results printed after Step 2, then each mart builds silently. The local database file is saved at `data/job_market_dw.duckdb`.

**Run individual steps** (useful for debugging):

```bash
duckdb data/job_market_dw.duckdb -c ".read 01_create_tables_dw.sql"
duckdb data/job_market_dw.duckdb -c ".read 02_load_schema_dw.sql"
# ... and so on
```

---

## 5. Run Option B — Docker + MotherDuck (Recommended)

**Use this when:** You want the pipeline to run in a clean, reproducible container and push results to MotherDuck so teammates and Power BI can access them.

**What it does:** Builds a Docker image with Python 3.12 + DuckDB, runs `run_pipeline.py` inside the container, and writes all schemas to your MotherDuck cloud database.

### Step 1 — Confirm `.env` points to MotherDuck

```env
DUCKDB_PATH=md:job_market_dw
MOTHERDUCK_TOKEN=your_actual_token_here
```

### Step 2 — Build and run

```bash
docker compose up --build --exit-code-from etl
```

| Flag | What it does |
|------|--------------|
| `--build` | Rebuilds the Docker image if any file changed |
| `--exit-code-from etl` | Exits as soon as the `etl` service finishes (not Airflow) |

### Step 3 — Watch the logs

You will see output like:

```
job-market-etl  | ✅ Connected to md:job_market_dw
job-market-etl  | 🚀 Running 01_create_tables_dw.sql ...
job-market-etl  | ✅ Done
job-market-etl  | 🚀 Running 02_load_schema_dw.sql ...
...
job-market-etl exited with code 0
```

**Exit code 0 = success.** Your data is now live in MotherDuck.

### Step 4 — Stop containers when done

```bash
docker compose down
```

---

## 6. Run Option C — Apache Airflow UI (Scheduled / Team)

**Use this when:** You want the pipeline to run automatically every day, monitor each step in a web UI, and see logs per task.

**What it does:** Starts an Airflow standalone server on `http://localhost:8080` with the DAG `job_market_dw_marts` pre-loaded. The DAG runs all 6 steps daily with automatic retries.

### Step 1 — Start Airflow

```bash
docker compose --profile airflow up --build
```

This starts both the `etl` service and the `airflow` service (the `--profile airflow` flag activates the Airflow container).

### Step 2 — Open the Airflow Web UI

Navigate to: **[http://localhost:8080](http://localhost:8080)**

Default login credentials (Airflow standalone auto-generates them — check container logs):

```bash
docker logs job-market-airflow | grep "Login with username"
```

### Step 3 — Trigger the DAG manually

1. Find **`job_market_dw_marts`** in the DAG list
2. Toggle it **ON** (the slider on the left)
3. Click the **▶ Trigger DAG** button (play icon on the right)
4. Click the DAG name → **Graph View** to watch all 6 tasks execute

### DAG Task Chain

```
01_create_tables_dw
        ↓
02_load_schema_dw
        ↓
03_create_flat_mart
        ↓
04_create_skills_mart
        ↓
05_create_priority_mart
        ↓
06_update_priority_mart
```

Each task calls `run_step(sql_filename)` from `run_pipeline.py`. If a task fails, Airflow retries it once after 2 minutes.

### Step 4 — Stop Airflow

```bash
docker compose --profile airflow down
```

---

## 7. What Each SQL Step Does

A quick reference so you know what is happening at each stage.

| File | Schema Created | Key Operation | Output |
|------|---------------|---------------|--------|
| `01_create_tables_dw.sql` | `main` | `DROP + CREATE TABLE` for star schema | 4 empty tables |
| `02_load_schema_dw.sql` | `main` | `INSERT INTO ... SELECT FROM read_csv(GCS or local)` | ~780K job rows loaded |
| `03_create_flat_mart.sql` | `flat_mart` | `ARRAY_AGG(STRUCT_PACK(...))` — packs all skills per job into one row | 1 row per job, no duplicates |
| `04_create_skills_mart.sql` | `skills_mart` | Monthly `GROUP BY` aggregations — counts per skill per month | 3 tables: dim_skill, dim_date_month, fact_skill_demand_monthly |
| `05_create_priority_mart.sql` | `priority_mart` | Initial snapshot of priority roles and their jobs | priority_roles + priority_jobs_snapshot |
| `06_update_priority_mart.sql` | `priority_mart` | `MERGE INTO` — updates, inserts, and deletes in one atomic SQL statement | Incrementally updated snapshot |

---

## 8. Verify the Pipeline Worked

Run these queries in **MotherDuck Studio** ([https://app.motherduck.com](https://app.motherduck.com)) or in a local DuckDB CLI session.

### Check core warehouse row counts

```sql
SELECT 'company_dim'       AS tbl, COUNT(*) AS rows FROM company_dim
UNION ALL
SELECT 'skills_dim',                COUNT(*)         FROM skills_dim
UNION ALL
SELECT 'job_postings_fact',         COUNT(*)         FROM job_postings_fact
UNION ALL
SELECT 'skills_job_dim',            COUNT(*)         FROM skills_job_dim;
```

Expected approximate counts:

| Table | Rows |
|-------|------|
| company_dim | ~140,000 |
| skills_dim | ~256 |
| job_postings_fact | ~787,000 |
| skills_job_dim | ~3,700,000 |

### Inspect flat_mart (zero duplicate job rows)

```sql
SELECT job_id, job_title_short, company_name, salary_year_avg, skills_and_types
FROM flat_mart.job_postings
LIMIT 5;
```

### Top 10 most in-demand skills

```sql
SELECT s.skills,
       SUM(f.postings_count)        AS total_postings,
       SUM(f.remote_postings_count) AS remote_jobs
FROM skills_mart.fact_skill_demand_monthly AS f
JOIN skills_mart.dim_skill             AS s ON f.skill_id = s.skill_id
GROUP BY s.skills
ORDER BY total_postings DESC
LIMIT 10;
```

### Verify MERGE INTO priority snapshot

```sql
SELECT job_title_short, priority_lvl, COUNT(*) AS job_count
FROM priority_mart.priority_jobs_snapshot
GROUP BY 1, 2
ORDER BY priority_lvl, job_count DESC;
```

---

## 9. Connect Power BI

The `powerbi/` folder contains the pre-built Power BI report definition. To connect it to your live MotherDuck data:

1. Open **Power BI Desktop**
2. Go to **Home → Get Data → More → DuckDB** (or use the MotherDuck connector)
3. Enter your MotherDuck connection string: `md:job_market_dw`
4. Authenticate with your MotherDuck token
5. Select the three mart tables:
   - `flat_mart.job_postings`
   - `skills_mart.fact_skill_demand_monthly` + `dim_skill` + `dim_date_month`
   - `priority_mart.priority_jobs_snapshot`
6. Click **Load** and open the existing report pages

The dashboard includes slicers for role and quarter, KPI cards for total job mentions / remote / health / avg salary, and charts for top skills, monthly trends, skill type breakdown, and priority jobs.

---

## 10. Troubleshooting

### "MOTHERDUCK_TOKEN is missing or invalid"
- Make sure `.env` exists (not just `.env.example`) and your token is pasted correctly with no extra spaces.
- Regenerate the token at [https://app.motherduck.com](https://app.motherduck.com) → Settings → Access Tokens.

### Docker build fails with "duckdb extension download error"
- This is a Windows networking issue in some corporate environments. Use Option A (local DuckDB CLI) or switch to a network that allows HTTPS to `extensions.duckdb.org`.

### Airflow container stuck at "initializing"
- Airflow standalone needs about 60–90 seconds to boot. Wait and refresh `http://localhost:8080`.
- Check logs: `docker logs job-market-airflow --tail 50`

### `02_load_schema_dw.sql` is slow (downloading from GCS)
- The first run downloads ~369 MB from GCS. Subsequent runs are faster if you cache `data/raw/` locally — `run_pipeline.py` detects that folder and uses local files automatically.

### `duckdb: command not found`
- Install via Homebrew: `brew install duckdb`

### Port 8080 already in use
- Stop whatever is using port 8080, or change the mapping in `docker-compose.yml`:
  ```yaml
  ports:
    - "8081:8080"   # use localhost:8081 instead
  ```

---

## Quick Reference — Run Commands

```bash
# Option A — Local DuckDB CLI (no Docker, no account)
duckdb data/job_market_dw.duckdb -c ".read build_dw_marts.sql"

# Option B — Docker + MotherDuck (recommended)
docker compose up --build --exit-code-from etl

# Option C — Apache Airflow UI on http://localhost:8080
docker compose --profile airflow up --build

# Stop all containers
docker compose down
docker compose --profile airflow down
```
