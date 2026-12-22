# BLS Productivity PySpark Medallion

Alternative implementation of the BLS Productivity & Costs medallion
(bronze / silver / gold) written in **pure PySpark (DataFrame API)**. It is the
parallel twin of the Spark Declarative Pipeline **BLS Productivity Medallion
Pipeline** (id `7cd5dc18-7513-4943-b010-97664c813a07`), whose datasets are
authored as SQL files under `BLS Productivity Medallion
Pipeline/transformations/`.

The two implementations are **deliberately separate**:

* **Different folders** — this project sits outside the SQL pipeline's root, so
  the pipeline's `transformations/**` glob can never pick these files up as
  pipeline source.
* **Different schemas** — writes go to `workspace.bls_pyspark_bronze`,
  `workspace.bls_pyspark_silver`, `workspace.bls_pyspark_gold` (same table names
  as the SQL version, but in their own schemas). The SQL pipeline owns
  `workspace.bls_bronze` / `bls_silver` / `bls_gold` and is never touched.
* **Shared raw sources (read-only)** — both read the same UC Volumes:
  `/Volumes/workspace/bls/raw_productivity` (12 BLS PR files) and
  `/Volumes/workspace/bls/raw_population` (ACS B01003 population JSON).

## Files and run order

| Script | Writes | Depends on |
| --- | --- | --- |
| `bronze.py` | `bls_pyspark_bronze.pr_data`, `pr_series`, 7 mapping tables, `population_acs` | raw volumes |
| `silver.py` | `bls_pyspark_silver.series_catalog`, `productivity_observations`, `population_annual` | bronze.py output |
| `gold.py` | `bls_pyspark_gold.population_stats_2013_2018`, `series_best_year`, `prs30006032_q01_population` | silver.py output |

Run them in order. Each script is fully self-contained (own helpers, own
schemas), idempotent (overwrite + overwriteSchema, i.e. full-refresh
semantics), and runnable as a notebook cell, a `%run`, or three sequential
Python file tasks in a job. `spark` is provided by the runtime. All code is
Spark Connect compatible (serverless / Standard): DataFrame API only, no RDD,
no JVM access; source file names use `_metadata.file_name`.

## Data quality (replaces pipeline expectations)

Plain PySpark has no SDP expectations, so each script's `enforce()` helper
emulates them: `drop_rules` remove violating rows, `warn_rules` only report,
and a NULL predicate (e.g. `period IN (...)` with a NULL period) counts as a
violation. Violation counts are logged per rule in a single aggregation pass.
This mirrors the SQL pipeline's ON VIOLATION DROP ROW / warn-only expectations
(non-null keys, valid periods, expected schema via explicit all-string read
schemas + trim + cast).

## Same analytical semantics as the SQL version

* pr.data.0.Current and pr.data.1.AllData overlap on 46,280 (series, year,
  period) keys — silver deduplicates, preferring `pr.data.0.Current` for the
  freshest revised value.
* Best year ranks on `round(sum(value), 6)` with an earliest-year tie-break so
  floating-point noise (e.g. 4.9 vs 4.8999999999999995) cannot fabricate a
  winner; Q05 annual averages are excluded from the quarterly sum.
* Population covers 2013-2024 except 2020 (ACS 1-year estimates did not run in
  2020); missing years join as NULL.

Expected results (verified for the SQL pipeline): Q1 mean 322,069,808,
sample stddev 4,158,441.04 (n=6); Q2 283 series; Q3 39 rows (1988-2026).

## Status

Authored and stored — **not yet executed**. Running it will create the three
`bls_pyspark_*` schemas and leave the SQL pipeline's tables untouched.
