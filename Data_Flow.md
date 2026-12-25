# Data Flow — Layer by Layer
## Job Market Data Warehouse & ETL Pipeline

> Every transformation from raw CSV bytes to Power BI dashboard, traced step by step.

---

## Overview — The Big Picture

```mermaid
flowchart TD
    subgraph SOURCE["☁️ SOURCE LAYER — Google Cloud Storage"]
        A1["job_postings_fact.csv\n256 MB · ~787K rows"]
        A2["company_dim.csv\n42 MB · ~140K rows"]
        A3["skills_job_dim.csv\n71 MB · ~3.7M rows"]
        A4["skills_dim.csv\n0.01 MB · 256 rows"]
    end

    subgraph INGEST["🐍 INGESTION LAYER — Python + run_pipeline.py"]
        B["run_pipeline.py\nreads .env · connects DuckDB/MotherDuck\nauto-swaps GCS → data/raw/ if cached"]
    end

    subgraph DW["🏛️ WAREHOUSE LAYER — main schema (Star Schema)"]
        C1["company_dim\nPK: company_id"]
        C2["skills_dim\nPK: skill_id"]
        C3["job_postings_fact\nPK: job_id · FK: company_id"]
        C4["skills_job_dim\nPK: skill_id + job_id (bridge)"]
    end

    subgraph MARTS["📦 MART LAYER — 3 Specialized Schemas"]
        D1["flat_mart.job_postings\n1 row per job · nested skills_and_types[]"]
        D2["skills_mart\ndim_skill · dim_date_month\nfact_skill_demand_monthly"]
        D3["priority_mart\npriority_roles · priority_jobs_snapshot\nMERGE INTO incremental updates"]
    end

    subgraph CONSUME["📊 CONSUMPTION LAYER — Power BI"]
        E["job_market_dashboard\nKPI cards · bar/line/donut charts\nrole & quarter slicers"]
    end

    subgraph ORCHESTRATION["⚙️ ORCHESTRATION — Docker + Airflow"]
        F["Docker Container\npython:3.12-slim"]
        G["Airflow DAG: job_market_dw_marts\n@daily · 7 tasks · retries=1"]
    end

    SOURCE --> INGEST
    INGEST --> DW
    DW --> MARTS
    MARTS --> CONSUME
    F --> INGEST
    G --> F
```

---

## Layer 1 — Source Layer

Raw CSV files stored on **Google Cloud Storage**. DuckDB reads them directly over HTTPS using `read_csv()`. No pre-processing is needed.

```mermaid
flowchart LR
    subgraph GCS["Google Cloud Storage\nhttps://storage.googleapis.com/sql_de/"]
        F1["company_dim.csv\n42 MB\n~140K companies"]
        F2["skills_dim.csv\n0.01 MB\n256 skills"]
        F3["job_postings_fact.csv\n256 MB\n~787K job postings"]
        F4["skills_job_dim.csv\n71 MB\n~3.7M skill-job links"]
    end

    subgraph LOCAL["Optional Local Cache\ndata/raw/ (gitignored)"]
        L1["Same 4 files\ndownloaded once\nauto-detected by run_pipeline.py"]
    end

    GCS -- "first run / no cache" --> DW["DuckDB read_csv()"]
    LOCAL -- "if data/raw/ exists" --> DW
```

**Key fact:** `run_pipeline.py` checks whether `data/raw/job_postings_fact.csv` exists. If yes, it rewrites the GCS URL to the local path before executing each SQL file. This makes repeat runs ~10x faster.

---

## Layer 2 — Ingestion Layer (Python + `.env`)

`run_pipeline.py` is the bridge between environment config and DuckDB execution.

```mermaid
flowchart TD
    ENV[".env file\nDUCKDB_PATH=md:job_market_dw\nMOTHERDUCK_TOKEN=xxx"]

    subgraph RUNNER["run_pipeline.py"]
        R1["load_dotenv()\nread DUCKDB_PATH + TOKEN"]
        R2{"DUCKDB_PATH\nstarts with md:?"}
        R3["connect to MotherDuck\nCREATE DATABASE IF NOT EXISTS\nUSE job_market_dw"]
        R4["connect to local\ndata/job_market_dw.duckdb\nor :memory:"]
        R5["run_step(sql_filename)\nexecute SQL file line by line"]
    end

    ENV --> R1
    R1 --> R2
    R2 -- "yes (cloud)" --> R3
    R2 -- "no (local)" --> R4
    R3 --> R5
    R4 --> R5
    R5 --> SQL["01 → 02 → 03 → 04 → 05 → 06 SQL files"]
```

---

## Layer 3 — Warehouse Layer (`main` schema)

**Step 01 → Step 02.** Creates and populates the normalized Star Schema. This is the single source of truth — all marts are built from here.

### Star Schema Structure

```mermaid
erDiagram
    company_dim {
        INTEGER company_id PK
        VARCHAR name
        VARCHAR link
        VARCHAR link_google
        VARCHAR thumbnail
    }
    skills_dim {
        INTEGER skill_id PK
        VARCHAR skills
        VARCHAR type
    }
    job_postings_fact {
        INTEGER job_id PK
        INTEGER company_id FK
        VARCHAR job_title_short
        VARCHAR job_title
        VARCHAR job_location
        VARCHAR job_via
        VARCHAR job_schedule_type
        BOOLEAN job_work_from_home
        VARCHAR search_location
        TIMESTAMP job_posted_date
        BOOLEAN job_no_degree_mention
        BOOLEAN job_health_insurance
        VARCHAR job_country
        VARCHAR salary_rate
        DOUBLE salary_year_avg
        DOUBLE salary_hour_avg
    }
    skills_job_dim {
        INTEGER skill_id PK_FK
        INTEGER job_id PK_FK
    }

    company_dim ||--o{ job_postings_fact : "company_id"
    job_postings_fact ||--o{ skills_job_dim : "job_id"
    skills_dim ||--o{ skills_job_dim : "skill_id"
```

### Step 01 — DDL (Drop & Create)

```mermaid
sequenceDiagram
    participant SQL as 01_create_tables_dw.sql
    participant DB as DuckDB (main schema)

    SQL->>DB: DROP TABLE IF EXISTS skills_job_dim
    SQL->>DB: DROP TABLE IF EXISTS job_postings_fact
    SQL->>DB: DROP TABLE IF EXISTS skills_dim
    SQL->>DB: DROP TABLE IF EXISTS company_dim
    Note over SQL,DB: Drop in FK-safe reverse order

    SQL->>DB: CREATE TABLE company_dim (company_id PK, ...)
    SQL->>DB: CREATE TABLE skills_dim (skill_id PK, ...)
    SQL->>DB: CREATE TABLE job_postings_fact (job_id PK, company_id FK, ...)
    SQL->>DB: CREATE TABLE skills_job_dim (skill_id+job_id PK, FK×2)
    Note over SQL,DB: Create in FK-safe forward order

    DB-->>SQL: SHOW TABLES → 4 empty tables confirmed
```

### Step 02 — Load (Extract from GCS → Insert into DuckDB)

```mermaid
sequenceDiagram
    participant GCS as GCS / data/raw/
    participant SQL as 02_load_schema_dw.sql
    participant DB as DuckDB (main schema)

    SQL->>GCS: read_csv(company_dim.csv)
    GCS-->>DB: INSERT INTO company_dim (~140K rows)

    SQL->>GCS: read_csv(skills_dim.csv) WHERE skills IS NOT NULL
    GCS-->>DB: INSERT INTO skills_dim (256 rows, nulls filtered)

    SQL->>GCS: read_csv(job_postings_fact.csv)
    GCS-->>DB: INSERT INTO job_postings_fact (~787K rows)

    SQL->>GCS: read_csv(skills_job_dim.csv)
    GCS-->>DB: INSERT INTO skills_job_dim (~3.7M rows)

    DB-->>SQL: Audit query → row counts for all 4 tables
```

> **Load order matters:** Dimensions load before facts, and the bridge table (`skills_job_dim`) loads last because its foreign keys reference both `skills_dim` and `job_postings_fact`.

---

## Layer 4 — Mart Layer

Three separate schemas, each serving a different analytical purpose. All built from the `main` warehouse tables.

---

### Mart A — `flat_mart` (Step 03)

**Purpose:** One row per job posting with all skills packed into a nested array. Zero joins needed for BI queries.

```mermaid
flowchart TD
    subgraph INPUT["Warehouse Tables (main)"]
        JPF["job_postings_fact\n~787K rows\n1 row per job"]
        CD["company_dim\n~140K rows"]
        SJD["skills_job_dim\n~3.7M rows\nup to 20 rows per job"]
        SD["skills_dim\n256 rows"]
    end

    subgraph TRANSFORM["SQL Transformation"]
        J1["LEFT JOIN company_dim\n→ add company_name"]
        J2["LEFT JOIN skills_job_dim\n→ expand to skill rows"]
        J3["LEFT JOIN skills_dim\n→ add skill name + type"]
        AGG["ARRAY_AGG(\n  STRUCT_PACK(\n    type := sd.type,\n    name := sd.skills\n  )\n)\nGROUP BY ALL"]
    end

    subgraph OUTPUT["flat_mart.job_postings"]
        OUT["~787K rows · 1 row per job\njob_id, job_title_short, company_name,\nsalary_year_avg,\nskills_and_types[\n  {type:'programming', name:'python'},\n  {type:'cloud', name:'aws'},\n  ...\n]"]
    end

    JPF --> J1
    CD --> J1
    J1 --> J2
    SJD --> J2
    J2 --> J3
    SD --> J3
    J3 --> AGG
    AGG --> OUTPUT
```

**Before vs After:**

```mermaid
flowchart LR
    subgraph BEFORE["❌ Before — Duplicate Rows Problem"]
        B1["job_id=1 · Python · salary=$120K"]
        B2["job_id=1 · SQL · salary=$120K"]
        B3["job_id=1 · AWS · salary=$120K"]
        B4["AVG(salary) counts $120K × 3 = WRONG"]
    end

    subgraph AFTER["✅ After — flat_mart with ARRAY_AGG"]
        A1["job_id=1 · salary=$120K\nskills_and_types=[\n  {python}, {sql}, {aws}\n]"]
        A2["AVG(salary) counts $120K × 1 = CORRECT"]
    end

    BEFORE -- "ARRAY_AGG\nSTRUCT_PACK\nGROUP BY ALL" --> AFTER
```

---

### Mart B — `skills_mart` (Step 04)

**Purpose:** Pre-aggregated monthly skill demand. A mini star schema inside the mart for fast time-series queries.

```mermaid
flowchart TD
    subgraph INPUT["Warehouse Tables (main)"]
        JPF2["job_postings_fact\njob_id, job_title_short,\njob_posted_date,\njob_work_from_home,\njob_health_insurance,\njob_no_degree_mention"]
        SJD2["skills_job_dim\nskill_id, job_id"]
        SD2["skills_dim\nskill_id, skills, type"]
    end

    subgraph TRANSFORM2["SQL Transformation"]
        DIM_SKILL["Copy skills_dim\n→ dim_skill"]
        DIM_DATE["DATE_TRUNC('month', job_posted_date)\n+ EXTRACT year/month/quarter\n→ dim_date_month"]
        CTE["CTE: job_postings_prepared\nINNER JOIN skills_job_dim\nflag booleans as 0/1 integers"]
        FACT["GROUP BY skill_id, month_start_date, job_title_short\nCOUNT(*) → postings_count\nSUM(is_remote) → remote_postings_count\nSUM(has_health_insurance)\nSUM(no_degree_mention)"]
    end

    subgraph OUTPUT2["skills_mart schema"]
        DS["dim_skill\n256 rows"]
        DD["dim_date_month\n1 row per distinct month"]
        FS["fact_skill_demand_monthly\nGrain: skill × month × job_title\nAll counts additive (safe to SUM in PBI)"]
    end

    SD2 --> DIM_SKILL --> DS
    JPF2 --> DIM_DATE --> DD
    JPF2 --> CTE
    SJD2 --> CTE
    CTE --> FACT --> FS
    DS -- "FK: skill_id" --> FS
    DD -- "FK: month_start_date" --> FS
```

**skills_mart Star Schema:**

```mermaid
erDiagram
    dim_skill {
        INTEGER skill_id PK
        VARCHAR skills
        VARCHAR type
    }
    dim_date_month {
        DATE month_start_date PK
        INTEGER year
        INTEGER month
        INTEGER quarter
        VARCHAR quarter_name
        VARCHAR year_quarter
    }
    fact_skill_demand_monthly {
        INTEGER skill_id PK_FK
        DATE month_start_date PK_FK
        VARCHAR job_title_short PK
        INTEGER postings_count
        INTEGER remote_postings_count
        INTEGER health_insurance_postings_count
        INTEGER no_degree_mention_count
    }

    dim_skill ||--o{ fact_skill_demand_monthly : "skill_id"
    dim_date_month ||--o{ fact_skill_demand_monthly : "month_start_date"
```

---

### Mart C — `priority_mart` (Step 05 → Step 06)

**Purpose:** Track which companies are hiring for business-priority roles. Supports incremental updates via `MERGE INTO` — no full rebuild needed when priorities change.

#### Step 05 — Initial Snapshot

```mermaid
flowchart TD
    subgraph SEED["Seed Data (hardcoded)"]
        PR["priority_roles\n(1, 'Data Engineer', 2)\n(2, 'Senior Data Engineer', 1)\n(3, 'Software Engineer', 3)"]
    end

    subgraph INPUT3["Warehouse Tables (main)"]
        JPF3["job_postings_fact"]
        CD3["company_dim"]
    end

    subgraph TRANSFORM3["INNER JOIN on job_title_short = role_name"]
        JOIN3["Filter only jobs matching\npriority role names\n→ attach company_name, priority_lvl\n→ stamp updated_at = CURRENT_TIMESTAMP"]
    end

    subgraph OUTPUT3["priority_mart schema"]
        PRL["priority_roles\n3 rows"]
        PJS["priority_jobs_snapshot\nAll jobs matching 3 priority roles\nupdated_at timestamp per row"]
    end

    SEED --> PRL
    JPF3 --> JOIN3
    CD3 --> JOIN3
    PRL --> JOIN3
    JOIN3 --> PJS
```

#### Step 06 — Incremental MERGE INTO Update

```mermaid
flowchart TD
    subgraph CHANGE["Business Priority Change Events"]
        CH1["UPDATE priority_roles\nData Engineer: priority 2 → 1"]
        CH2["UPSERT priority_roles\nINSERT (4, 'Data Scientist', 2)\nON CONFLICT DO UPDATE"]
    end

    subgraph SRC["Build Source Table"]
        SRC1["CREATE TEMP TABLE src_priority_jobs\nRe-join job_postings_fact + company_dim\n+ updated priority_roles\n→ fresh snapshot of all priority jobs"]
    end

    subgraph MERGE["MERGE INTO priority_jobs_snapshot"]
        M1["WHEN MATCHED\nAND priority_lvl CHANGED\n→ UPDATE priority_lvl + updated_at"]
        M2["WHEN NOT MATCHED\n(new Data Scientist rows)\n→ INSERT new rows"]
        M3["WHEN NOT MATCHED BY SOURCE\n(roles removed from priority_roles)\n→ DELETE stale rows"]
    end

    subgraph RESULT["Final State of priority_jobs_snapshot"]
        R1["Data Engineer rows → priority_lvl = 1 ✅"]
        R2["Senior Data Engineer rows → priority_lvl = 1 (unchanged) ✅"]
        R3["Software Engineer rows → priority_lvl = 3 (unchanged) ✅"]
        R4["Data Scientist rows → NEW inserted ✅"]
    end

    CHANGE --> SRC
    SRC --> MERGE
    M1 --> RESULT
    M2 --> RESULT
    M3 --> RESULT
```

---

## Layer 5 — Orchestration Layer

### Docker — Container Execution

```mermaid
flowchart LR
    subgraph HOST["Host Machine (macOS / Windows / Linux)"]
        ENV2[".env file\n(secrets, never in image)"]
        DATA["./data volume\n(raw CSVs + .duckdb file)"]
    end

    subgraph CONTAINER["Docker Container (python:3.12-slim)"]
        IMG["Dockerfile\npip install duckdb python-dotenv\nCOPY SQL files + run_pipeline.py"]
        RUN["CMD: python run_pipeline.py\nExecutes steps 01 → 06 → 07"]
    end

    subgraph CLOUD["MotherDuck Cloud"]
        MD["md:job_market_dw\nAll schemas written here"]
    end

    ENV2 -- "env_file: .env" --> CONTAINER
    DATA -- "volume mount: ./data:/app/data" --> CONTAINER
    CONTAINER -- "MOTHERDUCK_TOKEN\nover HTTPS" --> CLOUD

    style CONTAINER fill:#e8f4f8,stroke:#2196F3
    style CLOUD fill:#e8f8e8,stroke:#4CAF50
```

### Apache Airflow — DAG Task Chain

```mermaid
flowchart LR
    subgraph DAG["Airflow DAG: job_market_dw_marts · @daily · retries=1 · retry_delay=2min"]
        T1["01_create_tables_dw\nPythonOperator\nrun_step()"]
        T2["02_load_schema_dw\nPythonOperator\nrun_step()"]
        T3["03_create_flat_mart\nPythonOperator\nrun_step()"]
        T4["04_create_skills_mart\nPythonOperator\nrun_step()"]
        T5["05_create_priority_mart\nPythonOperator\nrun_step()"]
        T6["06_update_priority_mart\nPythonOperator\nrun_step()"]
        T7["07_export_powerbi_parquet\nPythonOperator\nexport_powerbi()"]
    end

    T1 --> T2 --> T3 --> T4 --> T5 --> T6 --> T7
```

**Failure behavior:**

```mermaid
flowchart TD
    T2_RUN["02_load_schema_dw runs"]
    FAIL{"Task fails?"}
    WAIT["Airflow waits 2 minutes"]
    RETRY["Retry once automatically"]
    SUCCESS["Mark as SUCCESS\n→ T3 starts"]
    FAILED["Mark as FAILED\n→ T3, T4, T5, T6, T7 all SKIPPED\nAlert shown in UI"]

    T2_RUN --> FAIL
    FAIL -- "yes" --> WAIT --> RETRY
    RETRY -- "succeeds" --> SUCCESS
    RETRY -- "fails again" --> FAILED
    FAIL -- "no" --> SUCCESS
```

---

## Layer 6 — Consumption Layer (Power BI)

```mermaid
flowchart TD
    subgraph MOTHERDUCK["MotherDuck Cloud (md:job_market_dw)"]
        FM["flat_mart.job_postings\n787K rows · 1 per job\nno joins needed"]
        SM1["skills_mart.fact_skill_demand_monthly\nadditive monthly counts"]
        SM2["skills_mart.dim_skill"]
        SM3["skills_mart.dim_date_month"]
        PM["priority_mart.priority_jobs_snapshot\nincremental snapshot"]
    end

    subgraph PBI["Power BI Dashboard"]
        subgraph SLICERS["Slicers (filters all visuals)"]
            S1["Role slicer\njob_title_short"]
            S2["Quarter slicer\nyear_quarter"]
        end
        subgraph KPIS["KPI Cards (top row)"]
            K1["Total Job Mentions"]
            K2["Remote Mentions"]
            K3["Health Insurance Mentions"]
            K4["Avg Salary ($)"]
        end
        subgraph CHARTS["Charts (main area)"]
            C1["Bar — Top 10 Skills\nby postings_count"]
            C2["Line — Monthly Trend\nskill demand over time"]
            C3["Donut — Skill Type Breakdown\nprogramming / cloud / analyst"]
            C4["Column — Priority Jobs\nby company"]
            C5["Bar — Priority Salary\navg salary by priority role"]
        end
    end

    FM --> K1
    FM --> K2
    FM --> K3
    FM --> K4
    SM1 --> C1
    SM1 --> C2
    SM2 --> C3
    SM3 --> S2
    PM --> C4
    PM --> C5

    style PBI fill:#fff3e0,stroke:#FF9800
    style MOTHERDUCK fill:#e8f8e8,stroke:#4CAF50
```

---

## Complete End-to-End Data Flow — Single Diagram

```mermaid
flowchart TD
    subgraph RAW["☁️ RAW — Google Cloud Storage"]
        CSV1["job_postings_fact.csv\n256 MB"]
        CSV2["company_dim.csv\n42 MB"]
        CSV3["skills_job_dim.csv\n71 MB"]
        CSV4["skills_dim.csv\n0.01 MB"]
    end

    subgraph STEP01["Step 01 — DDL"]
        S01["DROP + CREATE\n4 empty tables\nmain schema"]
    end

    subgraph STEP02["Step 02 — Load"]
        S02["read_csv → INSERT\ncompany_dim → skills_dim\n→ job_postings_fact → skills_job_dim\nAudit row counts"]
    end

    subgraph WAREHOUSE["🏛️ WAREHOUSE — main (Star Schema)"]
        W1["company_dim · 140K"]
        W2["skills_dim · 256"]
        W3["job_postings_fact · 787K"]
        W4["skills_job_dim · 3.7M"]
    end

    subgraph STEP03["Step 03 — flat_mart"]
        S03["4-table JOIN\nARRAY_AGG + STRUCT_PACK\nGROUP BY ALL\n→ 787K rows, 1 per job"]
    end

    subgraph STEP04["Step 04 — skills_mart"]
        S04["DATE_TRUNC months\nboolean → 0/1 flags\nGROUP BY skill × month × role\n→ additive fact table"]
    end

    subgraph STEP05["Step 05 — priority_mart init"]
        S05["Seed 3 priority roles\nINNER JOIN to get matching jobs\n→ initial snapshot"]
    end

    subgraph STEP06["Step 06 — MERGE INTO"]
        S06["UPDATE role priorities\nUPSERT new role\nMERGE INTO snapshot\nUPDATE / INSERT / DELETE"]
    end

    subgraph MARTS["📦 MARTS"]
        M1["flat_mart.job_postings"]
        M2["skills_mart\n(3 tables)"]
        M3["priority_mart\n(2 tables)"]
    end

    subgraph POWERBI["📊 Power BI Dashboard"]
        PB["KPIs · Bar · Line · Donut\nColumn · Slicers"]
    end

    RAW -- "run_pipeline.py\nread_csv()" --> STEP01
    STEP01 --> STEP02
    STEP02 --> WAREHOUSE
    WAREHOUSE --> STEP03 --> M1
    WAREHOUSE --> STEP04 --> M2
    WAREHOUSE --> STEP05 --> STEP06 --> M3
    M1 --> POWERBI
    M2 --> POWERBI
    M3 --> POWERBI
```

---

## Row Count Summary — Before and After Each Step

| Step | Action | Input Rows | Output Rows | Schema |
|------|--------|-----------|-------------|--------|
| 01 | DROP + CREATE | — | 4 empty tables | `main` |
| 02 | read_csv → INSERT | ~369 MB CSV | 787K + 140K + 256 + 3.7M | `main` |
| 03 | JOIN + ARRAY_AGG | 787K × up to 20 skill rows | **787K** (1 per job) | `flat_mart` |
| 04 | GROUP BY month × skill | 3.7M bridge rows | thousands of monthly aggregates | `skills_mart` |
| 05 | INNER JOIN priority roles | 787K jobs × 3 roles | subset of priority jobs | `priority_mart` |
| 06 | MERGE INTO | existing snapshot + new source | UPDATE + INSERT + DELETE applied | `priority_mart` |

---

## Key SQL Techniques Used Per Layer

```mermaid
mindmap
  root((Pipeline\nSQL Techniques))
    Warehouse Layer
      CREATE TABLE with PK + FK
      INSERT INTO SELECT FROM read_csv
      HEADER=true AUTO_DETECT=true
      WHERE skills IS NOT NULL
      UNION ALL audit query
    flat_mart
      LEFT JOIN x4 tables
      ARRAY_AGG to collapse rows
      STRUCT_PACK to nest struct
      GROUP BY ALL shorthand
    skills_mart
      DATE_TRUNC month
      EXTRACT year month quarter
      CASE WHEN boolean → integer
      CTE with WITH clause
      SUM of flag columns
      Composite PRIMARY KEY
    priority_mart
      Seed INSERT VALUES
      INNER JOIN role filter
      ON CONFLICT DO UPDATE
      CREATE TEMP TABLE
      MERGE INTO three-way
      WHEN MATCHED UPDATE
      WHEN NOT MATCHED INSERT
      WHEN NOT MATCHED BY SOURCE DELETE
      CURRENT_TIMESTAMP audit
```
