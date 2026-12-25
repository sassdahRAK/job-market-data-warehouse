# Presentation & Q&A Guide
## Job Market Data Warehouse — How to Present to Your Teacher

---

## Part 1: How to Present Each Slide Section

### Opening (Before You Show Slides)
Say this in the first 30 seconds:

> "This project solves a real data engineering problem — 369 MB of raw job posting CSVs that are too slow and messy to query directly. We built a full ETL pipeline using DuckDB, Docker, and Airflow that transforms those raw files into three clean Data Marts, ready for Power BI reporting."

**Why this works:** You state the problem → your solution → the result. The teacher knows immediately what they are grading.

---

### How to Present the Conclusion Slide (Slide 13)

Walk through each card in order. Do NOT just read the bullet points — explain the *why* behind each one.

#### Card 01 — Achievements
Say:
> "We loaded all 369 MB of raw data and ran an audit query at the end to confirm every row count matched the source. The Star Schema gives us a clean normalized warehouse, and the three marts give analysts pre-built, fast-query tables for different business questions."

#### Card 02 — Key Benefits
Say:
> "The most important benefit is zero duplicate job rows. When you join job postings directly to skills, each job multiplies by its skill count — so a job with 5 skills appears 5 times. We solved that by packing skills into a nested array per job using ARRAY_AGG and STRUCT_PACK. That means salary averages in Power BI are always accurate. The MERGE INTO update means we never rebuild the whole warehouse when priorities change — only affected rows are touched."

#### Card 03 — Next Steps
Say:
> "We identified three concrete improvements. Automated data tests would catch bad rows before they reach the marts. Partitioned CSV ingestion would speed up Step 2 for even larger datasets. And connecting live job APIs — like LinkedIn or Indeed — would make this a real-time pipeline instead of batch."

**Tip:** Always end with Next Steps because it shows the teacher you understand the project's limits and can think beyond the assignment.

---

## Part 2: Q&A — Most Likely Teacher Questions & How to Answer

### CATEGORY A — Architecture Questions

---

**Q: Why did you choose DuckDB over PostgreSQL or MySQL?**

> "DuckDB is an embedded columnar (OLAP) database — it runs inside the process, needs zero server setup, and can query millions of rows in seconds on a laptop. PostgreSQL and MySQL are row-oriented (OLTP) databases, better for transactional writes than analytical aggregations. For a read-heavy data warehouse with large CSV ingestion, DuckDB is the right tool. It also reads directly from GCS URLs and local files with one line of SQL."

---

**Q: What is a Star Schema and why did you use it?**

> "A Star Schema has one central fact table surrounded by dimension tables. Here, `job_postings_fact` is the fact table — it holds measurable events (each job posting). The dimensions are `company_dim` and `skills_dim` — they describe the who and what. The bridge table `skills_job_dim` connects facts to skills in a many-to-many relationship. We used it because it is the industry standard for data warehouses — queries are fast, the model is easy to understand, and BI tools like Power BI work naturally with it."

---

**Q: What is the difference between the Data Warehouse and the Data Marts?**

> "The warehouse (`main` schema) is normalized — data is split across four tables to eliminate redundancy and enforce foreign key integrity. The marts are denormalized views built on top of the warehouse, each optimized for a specific analytical question. `flat_mart` is for general job browsing with no joins. `skills_mart` is for monthly trend analysis. `priority_mart` is for tracking which companies are hiring for high-priority roles. The marts trade storage space for query speed."

---

**Q: Why did you use MotherDuck instead of just saving a local .duckdb file?**

> "A local `.duckdb` file only lives on one machine. MotherDuck is a serverless cloud backend for DuckDB — it gives everyone on the team access to the same live database without managing a server. Power BI can connect to it directly. It is essentially S3 for DuckDB databases."

---

### CATEGORY B — ETL / SQL Questions

---

**Q: What does MERGE INTO do and why is it better than DELETE + INSERT?**

> "MERGE INTO performs inserts, updates, and deletes in a single atomic SQL statement by comparing a source table against a target table. It is better than DELETE + INSERT because: (1) it is atomic — either all changes happen or none do, so there is no window where data is missing; (2) it only touches rows that actually changed, which is faster on large tables; (3) it handles three cases in one statement — matched rows get updated, new rows get inserted, and rows no longer in the source get deleted."

---

**Q: Why do you load dimensions before the fact table in Step 2?**

> "Foreign key constraint order. `job_postings_fact` has a foreign key to `company_dim` (`company_id`). If we tried to load facts first, the database would reject rows whose `company_id` does not yet exist in `company_dim`. Loading dimensions first guarantees all referenced keys exist before the fact rows arrive. The same principle applies to `skills_job_dim` — it references both `job_postings_fact` and `skills_dim`, so it must be loaded last."

---

**Q: What is ARRAY_AGG(STRUCT_PACK(...)) and why did you use it?**

> "It is DuckDB's way of collapsing multiple rows into one nested value. For each job posting, `skills_job_dim` has one row per skill — so a job with 5 skills has 5 rows. `ARRAY_AGG(STRUCT_PACK(type := sd.type, name := sd.skills))` groups those 5 rows into a single array column on the one job row. The result is `flat_mart.job_postings` has exactly one row per job — the same grain as `job_postings_fact`. Without this, any `AVG(salary)` in Power BI would be inflated because each salary would be counted once per skill."

---

**Q: What is the grain of `fact_skill_demand_monthly`?**

> "The grain is one row per unique combination of `(skill_id, month_start_date, job_title_short)`. That means for each skill, each month, and each job category, we store additive counts — total postings, remote postings, health insurance postings, and no-degree postings. Because these are additive measures, Power BI can safely SUM them across any dimension without double-counting."

---

### CATEGORY C — Pipeline / Infrastructure Questions

---

**Q: Why use Docker instead of just running Python scripts locally?**

> "Three reasons. First, reproducibility — Docker packages the exact Linux + Python + DuckDB version so every teammate gets identical results regardless of their OS. Second, the MotherDuck extension has known issues with Windows Application Control blocking DuckDB extension downloads; running inside a Linux container bypasses that completely. Third, it makes deployment easy — the same container that runs locally can run on any cloud server."

---

**Q: Why use Airflow for scheduling instead of a simple cron job?**

> "A cron job just runs a command — if it fails, you find out by checking logs manually. Airflow gives you a visual DAG graph showing task dependencies, automatic retries on failure, per-task execution logs in a web UI, and email/Slack alerting. For a 6-step pipeline where Step 3 must not run if Step 2 failed, Airflow's dependency management is essential. It also makes it easy to backfill missed runs."

---

**Q: What happens if Step 2 (data load) fails halfway through?**

> "Currently, Step 1 drops and recreates tables, so a re-run of the full pipeline is safe — it starts clean. However, a partial load in Step 2 would leave the warehouse in an inconsistent state until the next run. A production improvement would be to wrap Step 2 in an explicit transaction (`BEGIN; ... COMMIT;`) so a failure rolls back the entire load atomically. That is one of the reasons 'automated data tests' is listed as a next step."

---

**Q: Why is this batch processing and not real-time streaming?**

> "Job postings and hiring trends are updated once per day at most — they do not need millisecond latency like fraud detection or stock prices. Daily batch ETL is simpler to build, cheaper to run, and accurate enough for the analytical questions we are answering. Streaming would add Kafka or Flink to the stack, which adds significant operational complexity for no real benefit here."

---

### CATEGORY D — Results / Data Questions

---

**Q: How do you know the data loaded correctly?**

> "Step 2 ends with an audit query that prints the row count for all four tables. We can verify these against the known source file sizes — roughly 787,000 job postings, 140,000 companies, 256 skills, and 3.7 million skill-job links. Any major discrepancy would immediately indicate a load error."

---

**Q: What if the GCS source files change or disappear?**

> "The pipeline uses DuckDB's `read_csv` with GCS URLs. If the files move or change schema, Step 2 would fail. The mitigation already built in is local caching — if `data/raw/` exists, `run_pipeline.py` uses local files instead of GCS. For a production system, the next step would be versioned storage with schema validation on ingestion."

---

**Q: What does the Power BI dashboard actually show?**

> "Four KPI cards at the top: total job mentions, remote job count, health insurance mentions, and average salary. Below that: a bar chart of the top 10 most in-demand skills, a line chart of monthly skill demand trends, a donut chart breaking skills down by type (programming, cloud, analyst tools), and a column chart of priority job counts by company. Two slicers — role and quarter — filter all visuals simultaneously."

---

## Part 3: Presentation Tips

### Body Language & Delivery
- **Point to the slide** when you reference a specific number or term. Do not just say "as you can see" and wave at the screen.
- **Pause after each card** on the conclusion slide. Let the teacher absorb the point before you move on.
- **Slow down on technical terms** — say "MERGE INTO" and briefly explain it rather than rushing past it.

### If You Do Not Know an Answer
Never guess or bluff. Say exactly this:

> "That is a good question. I don't have that specific detail memorized right now, but my understanding is [closest honest answer]. I can verify that and follow up."

This is more professional than a wrong answer.

### If the Teacher Asks You to Demo
Have these three things ready to run live:

1. **MotherDuck Studio** open in a browser tab with the audit query ready to run
2. **Docker Desktop** showing the container running (or ready to run `docker compose up`)
3. **Power BI** open on the dashboard page

Run the audit query live — seeing real row counts on screen is the most convincing proof the pipeline works.

### Handling Follow-Up "Why" Questions
If the teacher asks "why did you do X?" and you are not sure, use this structure:

1. **State the problem** the choice solves
2. **Name the alternative** you considered
3. **Give one concrete reason** your choice is better for this use case

Example: *"Why DuckDB over Postgres?"* → "Postgres needs a running server (problem). DuckDB is embedded (your choice). For read-heavy analytical queries on CSVs, the columnar engine is 10–100x faster (concrete reason)."

---

## Quick Cheat Sheet — Numbers to Memorize

| Fact | Value |
|------|-------|
| Total raw data size | ~369 MB |
| Job postings loaded | ~787,000 rows |
| Companies | ~140,000 |
| Skills | 256 |
| Skill-job links | ~3.7 million |
| Number of SQL steps | 6 |
| Number of Data Marts | 3 (flat, skills, priority) |
| Airflow schedule | @daily |
| Airflow retries | 1 retry, 2-minute delay |
| Airflow UI port | localhost:8080 |
| Star Schema tables | 4 (company_dim, skills_dim, job_postings_fact, skills_job_dim) |
