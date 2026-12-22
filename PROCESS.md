# PROCESS.md — BLS Productivity & Costs Medallion Pipeline

Author: avinash9k5r@gmail.com · December 2026

This document covers the design decisions, trade-offs, AI usage, and lessons
learned from building the BLS Productivity & Costs data pipeline end to end:

1. **Raw ingestion** — notebook "BLS Productivity Raw File Ingestion" landing the
   12 BLS "Major Sector Productivity and Costs" files into the UC volume
   `workspace.bls.raw_productivity`, plus the Data USA / ACS B01003 population
   JSON into `workspace.bls.raw_population`.
2. **Medallion pipeline (primary implementation)** — the Spark Declarative
   Pipeline "BLS Productivity Medallion Pipeline" (16 datasets: 10 bronze, 3
   silver, 3 gold) authored as SQL under `transformations/`, writing to
   `workspace.bls_bronze` / `bls_silver` / `bls_gold`.
3. **PySpark twin (alternative implementation)** — `BLS Productivity PySpark
   Medallion/` (bronze.py, silver.py, gold.py), a pure DataFrame-API re-implementation stored but deliberately never executed.
4. **Deployment design (Step 3)** — a handover-ready Declarative Automation
   Bundle design (`bls_productivity`) plus operational runbook, documented in
   section 5 below.

---

## 1. Architecture

### Why a medallion model at all

The BLS source files are two very different kinds of input — a large time-series
observation set (`pr.data.0.Current` + `pr.data.1.AllData`, ~139K rows) and nine
catalog / mapping files — plus a foreign population dataset that had to be
joinable by year. The questions span all three sources. A bronze/silver/gold
split let me isolate each concern:

* **Bronze = schema enforcement.** Every file is read with an explicit all-string
  schema, trimmed, and cast to its target types. This is where the "expected
  schema" contract lives, so fixed-width padding, CRLF endings, and blank
  trailing lines are neutralized once, at the door, and can never silently
  change column meaning downstream. Non-null key expectations live here too.
* **Silver = business cleanup.** Deduplication, code-to-label decoding, and type
  normalization happen once, so gold stays trivially auditable. Two facts shaped
  this layer: the two `pr.data.*` files overlap on 46,280 (series, year, period)
  keys — Current carries fresher revised values — and every series code needs
  decoding from 7 mapping files before it is human-readable.
* **Gold = one table per question.** Each analytical question is implemented
  exactly once as a small query over already-clean silver data, so the answers
  are re-derivable and independently checkable.

### Why SQL (SDP) as the primary, PySpark as the twin

I made the Spark Declarative Pipeline the primary implementation and SQL the
authoring language, because:

* **Declarative ownership of dependency order.** 16 datasets with a many-to-many
  dependency graph (all silver tables fan in from bronze; gold fans in from
  silver). With `CREATE OR REFRESH MATERIALIZED VIEW` definitions, the pipeline
  resolves the DAG itself from the glob `transformations/**` — no orchestration
  glue, no run-order bugs, and full lineage for free.
* **Expectations are first-class.** `ON VIOLATION DROP ROW` vs warn-only
  expectations read as a declarative data-quality contract, tracked in the
  pipeline's event log rather than printed lines.
* **Refresh management for free.** Selective refresh (I refreshed only
  `series_best_year` after a one-file fix) and dry runs are built in. A dry run
  validated all 16 definitions before anything materialized.

The PySpark twin exists because the task asked for both approaches. It is a
  faithful re-implementation (same tables, same dedup, same tie-break rules) but
  deliberately quarantined: separate folder outside the pipeline's glob, and
  separate target schemas (`workspace.bls_pyspark_bronze/_silver/_gold`) so the
  two can never interfere. It also demonstrates what the declarative approach
  costs you when you hand-roll it: my `enforce()` helper re-implements
  expectations, and each script must manage its own run order.

### Handling re-running ingestion safely

Idempotency was the design constraint for the raw notebook:

* **Change detection without mtimes.** The intended design was HEAD-based skip
  logic (download only if `Content-Length`/`Last-Modified` differ). The twist:
  UC Volumes silently ignore `os.utime`, so local mtimes can't be compared to
  the server's. I replaced mtimes with a sidecar `_ingestion_manifest.json` in
  the volume recording size + last-modified per file; a file is skipped only if
  size matches, manifest entry matches, and the file exists.
* **Atomic writes.** Files download to a `.part` temp name and `os.replace` into
  place, so a killed run can never leave a half-written file that a later run
  would mistake for complete.
* **Self-healing.** If a file is missing or corrupted, the same skip logic
  re-downloads exactly that file. I tested this by deleting `pr.seasonal` and
  removing `pr.period` from the manifest: the next run re-fetched exactly those
  two and re-verified all 12.
* **Politeness.** BLS rejects generic HTTP clients with 403 (verified: same
  request 403s with a default User-Agent and 200s with an identified one), so
  the notebook sends a named User-Agent with a contact address.

Downstream, the medallion tables are batch materialized views over non-Delta
sources, so every refresh is a full recompute — cheap at this volume (~200K
rows total) and always consistent with the raw files.

### Answers produced (independently verified)

* Population 2013–2018: mean **322,069,808**, sample stddev **4,158,441.04** (n=6).
* Best year per series: **283 series**, each with best year, summed quarterly
  total, and readable labels (title, sector, measure, duration).
* PRS30006032 Q01 (Manufacturing hours worked, % change from previous quarter):
  39 rows, 1988–2026, population joined for 2013–2024 except 2020 (ACS 1-year
  estimates did not run in 2020).

---

## 2. Trade-offs and what I'd add before production

**Schema drift.** The bronze all-string schemas + explicit casts are the drift
contract today, but nothing *alerts* on drift. Before production: warn-only
expectations on mapping coverage (they exist) wired to SQL alerts; a freshness
check comparing the volume's file manifest against the last pipeline update;
and a test on column count/row-count deltas between refreshes. BLS occasionally
adds files (a `pr.data.2.*` would silently join the glob today — good for
coverage, but I'd want the expectation log to flag the row-count jump).

**Data volume.** Trivial here (tens of thousands of rows per table). The full
recompute-per-refresh MV design stops being right somewhere around tens of
millions of rows; at that point the `pr.data` ingestion becomes a streaming
table with Auto Loader, and the observation layer becomes incrementally
refreshable. The silver dedup window would also need to become a MERGE keyed on
(series_id, year, period) rather than a full ROW_NUMBER pass.

**Cost.** Serverless compute with full recomputes is cheap at this scale but
proportional to refresh frequency. Before production I'd chain ingestion →
pipeline in one job (BLS publishes on a known monthly/quarterly cadence),
refresh on that cadence, and stop paying for daily recomputes that can't see
new data. Right now nothing is scheduled at all.

**Access control.** Everything currently lives under my personal `workspace`
catalog. For a client: move to a governed catalog with schemas per layer, grants
 (analysts read gold + silver, engineers own bronze), governed tags for
discovery, and no direct write access to the raw volume outside the ingestion
identity. No PII exists in this data, so row/column policies aren't needed.

**Monitoring.** The biggest real gap. Expectations record violations, but nobody
is paged. I'd add: a SQL alert on gold freshness (last refresh age), an alert
on expectation drop-count spikes (a BLS format change would show up as an
explosion in dropped rows), and a scheduled check that the raw-volume manifest
still lists 12 healthy files.

**Population source.** The current population input is a one-time pasted API
snapshot. In production this becomes a scheduled API fetch (Data USA Tesseract
or Census directly) with year-backfill and explicit handling of the 2020 gap,
rather than a hand-landed JSON whose lineage is "someone pasted it".

---

## 3. AI usage

I used the Databricks Genie Code agent (in-workspace AI assistant) as a
pair programmer throughout, and treated it the way I'd treat a strong but
unaccountable colleague: it drafts, I verify.

**Where AI was used:**

* **All code drafting** — the ingestion notebook, all 16 pipeline SQL files, and
  the three PySpark scripts. I specified the design decisions (medallion split,
  flat schema naming, dedup preferring the Current file, expectation policy:
  drop on bad keys, warn on missing values); the agent produced the code and ran
  it itself on serverless compute.
* **Debugging** — three memorable cases: (1) the initial `workspace.bls.bronze`
  three-part schema name failed with `REQUIRES_SINGLE_PART_NAMESPACE`, fixed by
  flat schemas; (2) BLS returning 403 to all downloads, diagnosed by the agent
  as User-Agent filtering and fixed with a named UA; (3) `os.utime` not
  persisting on UC volumes, which the agent discovered by testing and which
  forced the manifest redesign.
* **Explanation** — I asked it to walk me through how each question's data flows
  bronze → silver → gold and what exactly changes between the bronze and
  silver population tables, as a comprehension check on my own design.
* **Exploratory analysis** — querying schemas, verifying the raw files'
  characteristics (tab-delimited, padded, CRLF, blank trailing lines) before
  writing ingestion.

**How I validated and corrected its output:**

* **Independent recomputation of every answer.** This is the part I'd emphasize.
  The agent's gold tables were verified against a *separate path* — plain
  Python/pandas parsing the raw volume files directly, never touching the
  pipeline's tables. Question 1 was recomputed with `statistics.stdev` in pure
  Python; questions 2 and 3 with pandas group-bys over the raw files.
* **The verification caught a real bug.** The pandas cross-check initially
  disagreed on 2 of 283 series' best years. Root cause: Spark's floating-point
  `SUM` accumulated one year's total as 4.8999999999999995 against another
  year's exact 4.9, so a mathematical tie was broken by accumulation noise —
  in a direction that depended on row order. Fix: rank on `round(sum(value), 6)`
  (the data carries one decimal, so this only kills noise) with an explicit
  earliest-year tie-break. After the fix, 283/283 matched.
* **Errors in the verification itself were also caught and fixed** — e.g. a
  window function used in a WHERE clause, and a pandas series-comparison
  failure. The lesson cuts both ways: the checking code is code too, and its
  bugs look exactly like the target's bugs until you read them.
* **Behavioral tests where possible** — the ingestion self-heal test (delete a
  file, remove a manifest entry, re-run, confirm exactly two re-downloads) was
  an explicit test of the skip logic rather than trust in its reading.

The workflow pattern that worked: let AI move fast on drafting and mechanical
  verification, but require every number that matters to survive an
  independently-implemented recomputation before believing it.

---

## 4. Retrospective — what was hardest to get right

1. **Floating-point ties in the best-year question.** The sneakiest bug of the
   project, and it would have shipped: two of 283 series have two years with
   mathematically identical quarterly sums, and Spark's SUM accumulation order
   made one of them infinitesimally smaller. The gold table was "correct" by its
   own logic and wrong about the business question. Only a cross-check written
   by a different tool (pandas) surfaced it. Takeaway: deterministic tie-breaks
   must be defined on *rounded* keys, or they aren't deterministic at all.

2. **Deduplication semantics I didn't know at design time.** I discovered the
   46,280-key overlap between Current and AllData only during verification, when
   my first independent check (summing straight over bronze) disagreed with the
   pipeline. The bug was in the *check* — it double-counted — but designing the
   check is what forced the dedup rule to become explicit and documented.
   Verification isn't a rubber stamp; it's where hidden semantics get dragged
   into the open.

3. **Change detection without mtimes.** The UC-Volume `os.utime` behavior cost a
   redesign mid-build (mtime → manifest), but the manifest ended up strictly
   better: it's inspectable, diffable, and survives file copies.

4. **Naming the layers inside UC constraints.** Unity Catalog doesn't nest
   schemas, so `bls.bronze`/`bls.silver`/`bls.gold` became flat
   `bls_bronze`/`bls_silver`/`bls_gold`. A small thing, but it touched every
   file, and getting it wrong early would have meant a painful rename.

5. **Keeping two implementations honest about separation.** Storing a PySpark
   twin next to a glob-loaded SQL pipeline invites accidental pickup as source
   files, and twin tables sharing schemas would make results indistinguishable.
   The quarantine (separate root folder, separate schemas, shared raw sources
   read-only) had to be a deliberate, documented decision rather than an
   accident of layout.

---

## 5. Step 3 — Making it deployable

### 5.1 The approach in one paragraph

What the client's team receives is not a workspace full of resources I created
through the UI — it is a **Declarative Automation Bundle (DAB)** named
`bls_productivity` in **their Git repository**: the 16 pipeline SQL files, the
ingestion notebook, the orchestrated refresh job, monitoring alerts, and the
access model, all as code. One command (`databricks bundle deploy --target prod`)
creates or updates every resource in their workspace, so onboarding an
environment is a deploy, and every future change is a pull request. After
handover, nothing depends on my account, my folder, or my memory of what I
clicked.

Why a bundle over the alternatives:

* **vs. UI-created resources** (what exists in *this* workspace today):
  not reproducible, not reviewable, ownership stuck to whoever created them.
* **vs. Terraform / raw CLI scripts**: DABs are native — no second toolchain,
  built-in dev/prod targets with variable overrides, and `bundle validate`
  gating every deploy.
* **The Git requirement is a feature**: a bundle root must live in a Git-backed
  folder. This workspace has no Git folder, which is exactly why I'm delivering
  the design (per the user's choice) rather than a deployed bundle here — in the
  client's workspace the repo is the source of truth from day one.

### 5.2 Bundle layout

```
bls_productivity/                          # bundle root, lives in the client's Git repo
├── databricks.yml                         # name, variables, dev/prod targets
├── README.md                              # the runbook from 5.5, client-facing
├── resources/
│   ├── medallion_pipeline.pipeline.yml    # the SDP pipeline
│   ├── bls_refresh.job.yml                 # chained ingest → pipeline, on a schedule
│   ├── bls_schemas.grants.yml              # UC schemas + grants (optional; see 5.4)
│   └── bls_monitoring.alerts.yml           # freshness + ingestion-health alerts
└── src/
    ├── notebooks/
    │   └── bls_raw_ingestion.py            # the ingestion notebook, source format
    └── pipelines/bls_medallion/
        └── transformations/                # the 16 SQL files, unchanged logic
            ├── bronze/*.sql   (10 files)
            ├── silver/*.sql   (3 files)
            └── gold/*.sql     (3 files)
```

The PySpark twin ships in the repo too (e.g. under `reference/pyspark_twin/`)
but is **not** a bundle resource — it's documentation of the alternative
implementation, never deployed.

### 5.3 Core configuration

**databricks.yml** — parameterize everything environment-specific:

```yaml
bundle:
  name: bls_productivity

include:
  - resources/*.yml

variables:
  catalog:
    description: UC catalog holding the bls_* schemas and raw volumes
    default: workspace
  warehouse_name:
    description: SQL warehouse the monitoring alerts run on
    default: Shared Serverless Warehouse
  alert_email:
    default: data-eng@example.com

targets:
  dev:
    default: true
    mode: development
    variables: { catalog: workspace }

  prod:
    mode: production
    variables: { catalog: bls_prod }
    resources:          # target-scoped override
      pipelines:
        bls_medallion:
          development: false
```

**resources/medallion_pipeline.pipeline.yml** — the pipeline itself:

```yaml
resources:
  pipelines:
    bls_medallion:
      name: 'BLS Productivity Medallion [${bundle.target}]'
      catalog: ${var.catalog}
      configuration:
        catalog: ${var.catalog}   # read as ${catalog} inside the SQL files
      libraries:
        - glob:
            include: ../src/pipelines/bls_medallion/transformations/**
      root_path: ../src/pipelines/bls_medallion
      serverless: true
      continuous: false          # triggered by the job, never continuous
      photon: true
      development: true          # overridden to false in the prod target
      permissions:
        - level: CAN_RUN
          group_name: data-eng
```

**resources/bls_refresh.job.yml** — the whole refresh is one job: land raw
files, then update the pipeline, on BLS's monthly publication cadence:

```yaml
resources:
  jobs:
    bls_refresh:
      name: 'BLS Productivity Refresh [${bundle.target}]'
      tasks:
        - task_key: ingest_raw
          notebook_task:
            notebook_path: ../src/notebooks/bls_raw_ingestion.py
            base_parameters:      # notebook writes into these, never its own defaults
              catalog: ${var.catalog}
        - task_key: refresh_medallion
          pipeline_task:
            pipeline_id: ${resources.pipelines.bls_medallion.id}
          depends_on:
            - task_key: ingest_raw
      schedule:
        quartz_cron_expression: '0 0 7 6 * ?'   # 07:00 on the 6th, monthly
        timezone_id: America/New_York
      email_notifications:
        on_failure: [ ${var.alert_email} ]
      permissions:
        - level: CAN_MANAGE
          group_name: data-eng
        - level: CAN_VIEW
          group_name: analysts
```

The ingestion skip-logic (manifest-based, from section 1) is what makes a
scheduled rerun safe and cheap: nothing changed upstream means nothing
downloads and the pipeline update is a no-op refresh.

**resources/bls_monitoring.alerts.yml** — two alerts, Alert V2 schema, so a
silent failure pages someone. Both run daily on the shared warehouse:

```yaml
resources:
  alerts:
    gold_stale:
      display_name: '[${bundle.target}] BLS gold tables stale'
      query_text: 'SELECT max(year) AS latest_gold_year FROM ${var.catalog}.bls_gold.prs30006032_q01_population'
      warehouse_id: ${var.warehouse_id}
      evaluation:
        comparison_operator: 'LESS_THAN'      # tune to BLS publication lag (currently 2026 data)
        source: { name: latest_gold_year }
        threshold: { value: { double_value: 2026 } }
        notification:
          subscriptions: [ { user_email: ${var.alert_email} } ]
      schedule:
        pause_status: 'UNPAUSED'
        quartz_cron_schedule: '0 0 9 * * ?'
        timezone_id: 'America/New_York'

    ingestion_healthy:
      display_name: '[${bundle.target}] BLS bronze row count collapsed'
      query_text: 'SELECT count(*) AS bronze_rows FROM ${var.catalog}.bls_bronze.pr_data'
      warehouse_id: ${var.warehouse_id}
      evaluation:
        comparison_operator: 'LESS_THAN'      # healthy refresh lands ~138K rows
        source: { name: bronze_rows }
        threshold: { value: { double_value: 100000 } }
        notification:
          subscriptions: [ { user_email: ${var.alert_email} } ]
      schedule:
        pause_status: 'UNPAUSED'
        quartz_cron_schedule: '0 5 9 * * ?'
        timezone_id: 'America/New_York'
```

The second alert is the safety net for the failure mode I'd worry most about:
a BLS file-format change or a vanished file that mass-drops rows at bronze —
the dropped-row count shows up in the pipeline's expectation metrics, and the
row-count floor catches it even if it happens quietly.

### 5.4 Parameterizing for the client's environment

The SQL files as written hardcode `workspace.bls_bronze` etc., because that
was this workspace's catalog. For the client, every fully-qualified name in the
16 SQL files becomes parameterized via the pipeline's `configuration` map
(set to `${var.catalog}` in the bundle, above), which pipeline SQL reads with
`SET`-style string interpolation — e.g.
`CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.bls_bronze.pr_data`. The
savings: one repo, three environments (a developer's dev target, staging, prod),
no per-environment SQL edits. Two setup notes for the client team:

* Pipeline `configuration` values are plain string substitution into SQL —
  verify identifier interpolation once on their runtime version during setup
  (it's the same `${key}` mechanism Databricks documents for pipeline
  parameters), and parameterize at the catalog level only, not per-table.
* UC schemas (`bls_bronze`/`bls_silver`/`bls_gold`) and the two raw volumes must
  pre-exist in the target catalog. Either declare them as bundle `schemas` and
  `volumes` resources with `grants` (my recommendation — schema creation and
  grants become reviewable code), or keep a one-time `setup.sql`. The raw
  volume + schema are already created idempotently by the ingestion notebook
  itself.

Grant model: `data-eng` owns the bundle and CAN_MANAGE the job/pipeline;
analysts get SELECT on `bls_gold` and `bls_silver` only; nobody but the
scheduled job's service principal writes bronze. The BLS data is public — no
masking/row policies needed — but the raw volume should be read-only to
humans so the manifest-based skip logic can't be desynced by hand edits.

### 5.5 Handover runbook (what the client team actually does)

1. Create a repo `bls-productivity` in their Git provider and drop the bundle
   in at the root; clone it into a Databricks Git folder (Repos).
2. Set environment values: catalog name, warehouse name, alert email in
   `databricks.yml` (or via bundle variable overrides in CI).
3. One-time: ensure the target catalog exists and the bundle's schema/volume
   resources are enabled (or run `setup.sql`), and create the `data-eng` /
   `analysts` groups if they don't exist.
4. From the Git folder root: `databricks bundle validate --strict --target prod`,
   then `databricks bundle deploy --target prod`. This creates the pipeline,
   the chained job with its schedule, and both alerts — nothing else to click.
5. First run: `databricks bundle run bls_refresh --target prod` (or Run Now in
   the UI), then check the pipeline's Expectations panel — dropped and warned
   row counts should match the baseline from this build (~blank-line drops at
   bronze, zero warns at silver).
6. Ongoing: changes land via PR → `bundle validate` → `bundle deploy`; the
   schedule takes it from there.

### 5.6 Keeping it running after I'm gone

* **Cadence**: BLS publishes the PR series roughly monthly; the job runs on the
  6th at 07:00 ET. Reruns are idempotent end-to-end (manifest skip logic +
  full-refresh MVs), so an extra manual run is always safe.
* **Ownership**: the schedule runs under a service principal in the `data-eng`
  group, not a person — alerts, runs, and deploys survive staff changes.
* **Monitoring**: the two alerts above page `data-eng`; the pipeline's
  expectation metrics (drop/warn counts per dataset) are the first place to
  look when one fires. A BLS format change will show up as a bronze drop-count
  spike; a network/UA problem shows up as an ingestion-task failure email.
* **Change management**: schema or logic edits go through a PR, `bundle
  validate`, deploy, then a pipeline full refresh (`CREATE OR REFRESH` MVs
  pick up new definitions; a dry run validates SQL before any materialization).
* **Disaster recovery**: the raw volumes are the source of truth; every bronze/
  silver/gold table is derived and rebuildable with one full-refresh update
  (~minutes at this volume). The pipeline also keeps rewind points for going
  back to a known-good update. Git holds the code; the workspace holds only
  data and deployed resources.

### 5.7 Migrating off this workspace's hand-built resources

The resources in *this* workspace (UI-created pipeline id `7cd5dc18…`, the
notebook, the volume) were the development environment — the proof, not the
product. In the client's workspace the bundle-deployed pipeline is the real
one. If a team wants to adopt existing UI-created resources instead of
re-deploying, `databricks bundle generate` can absorb them into the bundle; my
recommendation is a clean bundle deploy and retiring the hand-built twin once
verified, so there is exactly one source of truth in Git.

