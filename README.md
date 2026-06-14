# NYC 311 Ingestion Pipeline (Socrata API to Databricks Lakehouse)

A scheduled batch data pipeline that ingests **NYC 311 Service Requests** live from the
[NYC Open Data Socrata API](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2010-to-Present/erm2-nwe9)
and lands them in a **Databricks Delta Lake** using a **bronze / silver / gold** medallion
architecture. Loads are **incremental** (watermarked by `created_date`) and the silver upsert
uses **Delta `MERGE`**, so re-running a batch never creates duplicates.

The pipeline is orchestrated with **Databricks Workflows** on a daily schedule and runs the same
code locally with PySpark + Delta for development and demos.

---

## Architecture

```
NYC Open Data (Socrata REST API)
            │  paged pulls, incremental by created_date watermark
            ▼
   ┌──────────────────┐
   │  BRONZE (Delta)  │  raw records as-is, append-only + ingestion metadata
   └──────────────────┘
            │  typecast, trim, standardize, dedupe latest-per-key
            ▼
   ┌──────────────────┐
   │  SILVER (Delta)  │  cleaned, deduped, MERGE upsert (idempotent)
   └──────────────────┘
            │  data-quality gate (raises on critical failure)
            ▼
   ┌──────────────────┐
   │   GOLD (Delta)   │  serving aggregates, recomputed each run
   └──────────────────┘
```

**Gold tables**
- `daily_complaints_by_borough` — daily request counts by borough and complaint type
- `agency_load` — per-agency volume, closed count, and average resolution hours

---

## Why these choices

- **Medallion architecture** keeps raw data immutable (bronze) and separates cleaning (silver)
  from business logic (gold), which makes reprocessing and debugging straightforward.
- **Incremental watermark** means each run only pulls records newer than the last processed
  `created_date`, so the job stays cheap as the source grows.
- **Delta `MERGE` upsert** makes the pipeline idempotent: re-running the same window updates
  existing keys instead of duplicating them. Late-arriving updates to an existing request win.
- **Compute / IO separation**: all transformation logic lives in pure
  `DataFrame -> DataFrame` functions (`clean_bronze`, `dedupe_latest`, the gold builders,
  the DQ checks), with Delta reads/writes as thin wrappers. This is what makes the logic
  unit-testable without a Delta runtime (see `tests/`).

---

## Run it locally

```bash
pip install -r requirements.txt          # needs Java 17+ for Spark

# Offline demo on bundled sample data (no network needed):
python pipeline.py --source sample

# Live pull from the NYC Open Data API:
export SOCRATA_APP_TOKEN=your_token       # optional, raises the rate limit
python pipeline.py --source api
```

Outputs land under `./lake/{bronze,silver,gold}` and the watermark is tracked in
`./lake/_state/watermark.json`. Re-run `--source sample` twice to confirm the row count in
silver does not change: that is the idempotent MERGE working.

Run the logic tests (no Delta required):

```bash
python tests/test_transform.py     # or: pytest -q
```

---

## Run it on Databricks

1. Add this repo as a **Databricks Git folder** (Repos).
2. Import `databricks/workflow_job.json` with the Databricks CLI:
   ```bash
   databricks jobs create --json @databricks/workflow_job.json
   ```
   This creates a 4-task job (`bronze_ingest -> silver_transform -> data_quality_gate ->
   gold_aggregate`) on a daily 6am ET schedule.
3. Point `lakehouse.root` in `config/pipeline_config.yaml` at a Unity Catalog volume or DBFS path.

On Databricks, Spark and Delta come with the runtime, so the only extra libraries are
`requests` and `pyyaml` (already declared on the bronze task).

---

## Project structure

```
nyc-data-ingestion-pipeline/
├── pipeline.py                 # orchestrator: bronze -> silver -> DQ -> gold
├── config/pipeline_config.yaml # source, paths, keys, DQ thresholds
├── src/
│   ├── ingest.py               # bronze: Socrata API paging + raw Delta write
│   ├── transform.py            # silver: pure clean/dedupe + Delta MERGE upsert
│   ├── aggregate.py            # gold: pure aggregate builders + writer
│   ├── data_quality.py         # DQ checks + gate
│   └── utils.py                # Spark/Delta session, config, watermark state
├── notebooks/                  # Databricks notebooks (01-04)
├── databricks/workflow_job.json# Databricks Workflows job definition
├── scripts/generate_sample.py  # builds the offline sample dataset
├── tests/test_transform.py     # logic tests on plain Spark
└── data/sample_311.json        # bundled sample with edge cases
```

---

## Data quality checks

Run against silver before gold is built; critical failures abort the run:
- `row_count_positive` — silver is non-empty
- `no_null_keys` — every row has a `unique_key` (critical)
- `keys_unique` — no duplicate primary keys after MERGE (critical)
- `freshness` — newest record within the configured age window (warning)

---

## Source

NYC Open Data, *311 Service Requests from 2010 to Present* (dataset `erm2-nwe9`), served via the
Socrata SODA API. Public, no key required for moderate volumes; an app token raises rate limits.
