"""Silver layer for the BLS Productivity & Costs medallion — PySpark implementation.

DataFrame-API twin of the Spark Declarative Pipeline's
transformations/silver/*.sql. Fully separate from the SQL pipeline:

* reads workspace.bls_pyspark_bronze (written by bronze.py), never bls_bronze,
* writes workspace.bls_pyspark_silver, never the pipeline's bls_silver,
* lives outside the pipeline's transformations/** glob.

Silver responsibilities, identical to the SQL version:
* series_catalog — decode every series with readable labels via LEFT JOINs to
  the bronze mapping tables.
* productivity_observations — deduplicate observations across pr.data files
  (the same series-year-period key appears in both pr.data.0.Current and
  pr.data.1.AllData; Current carries the freshest revised value), then join the
  catalog and period mapping. Mapping coverage problems are warn-only.
* population_annual — whole-number population per nation-year.

Run after bronze.py. Spark Connect compatible; `spark` comes from the notebook
or job-task runtime. NOT YET EXECUTED — stored as the alternative implementation.
"""

from pyspark.sql import Window, functions as F

BRONZE = "workspace.bls_pyspark_bronze"
SILVER = "workspace.bls_pyspark_silver"


def bronze(name: str):
    return spark.table(f"{BRONZE}.{name}")


def enforce(df, table: str, drop_rules=(), warn_rules=()):
    """Same expectation emulation as bronze.py (kept local so each script is
    standalone): log per-rule violation counts, filter only drop_rules.
    NULL predicates count as violations."""
    drop_rules = [(n, F.coalesce(c, F.lit(False))) for n, c in drop_rules]
    warn_rules = [(n, F.coalesce(c, F.lit(False))) for n, c in warn_rules]
    if not drop_rules and not warn_rules:
        return df
    counts = df.agg(
        *[F.sum(F.when(~c, F.lit(1)).otherwise(F.lit(0))).alias(n)
          for n, c in drop_rules + warn_rules]
    ).first()
    for name, _ in drop_rules:
        print(f"[silver.{table}] expectation {name}: {counts[name] or 0} violating rows dropped")
    for name, _ in warn_rules:
        print(f"[silver.{table}] expectation {name}: {counts[name] or 0} violating rows kept (warn only)")
    keep = F.lit(True)
    for _, rule in drop_rules:
        keep = keep & rule
    return df.where(keep)


def write(df, name: str) -> None:
    (df.write.mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{SILVER}.{name}"))
    print(f"[silver.{name}] wrote {spark.table(f'{SILVER}.{name}').count()} rows")


# ---------------------------------------------------------------- catalog

def build_series_catalog():
    """One row per series, codes decoded to readable labels."""
    s = bronze("pr_series").alias("s")
    sec = bronze("pr_sector").alias("sec")
    cl = bronze("pr_class").alias("cl")
    m = bronze("pr_measure").alias("m")
    d = bronze("pr_duration").alias("d")
    se = bronze("pr_seasonal").alias("se")
    df = (
        s
        .join(sec, F.col("sec.sector_code") == F.col("s.sector_code"), "left")
        .join(cl, F.col("cl.class_code") == F.col("s.class_code"), "left")
        .join(m, F.col("m.measure_code") == F.col("s.measure_code"), "left")
        .join(d, F.col("d.duration_code") == F.col("s.duration_code"), "left")
        .join(se, F.col("se.seasonal_code") == F.col("s.seasonal"), "left")
        .select(
            F.col("s.series_id"),
            F.col("s.sector_code"), F.col("sec.sector_name"),
            F.col("s.class_code"), F.col("cl.class_text"),
            F.col("s.measure_code"), F.col("m.measure_text"),
            F.col("s.duration_code"), F.col("d.duration_text"),
            F.col("s.seasonal"), F.col("se.seasonal_text"),
            F.col("s.base_year"),
            F.col("s.footnote_codes").alias("series_footnote_codes"),
            F.col("s.series_title"),
            F.col("s.begin_year"), F.col("s.begin_period"),
            F.col("s.end_year"), F.col("s.end_period"),
        )
    )
    return enforce(df, "series_catalog", drop_rules=[
        ("series_id_present", F.col("series_id").isNotNull())])


# ------------------------------------------------------------ observations

def build_productivity_observations():
    """One clean row per series-year-period observation.

    Dedup ranks overlapping keys with pr.data.0.Current first (priority 0), so
    the Current file's fresher value wins. Requires series_catalog to already
    be written to the silver schema.
    """
    source_priority = F.when(F.col("source_file") == "pr.data.0.Current", F.lit(0)).otherwise(F.lit(1))
    dedup_rank = Window.partitionBy("series_id", "year", "period").orderBy(
        source_priority, F.col("source_file"))
    obs = (
        bronze("pr_data")
        .withColumn("__rn", F.row_number().over(dedup_rank))
        .where(F.col("__rn") == 1)
        .drop("__rn", "source_file")
        .alias("o")
    )
    catalog = spark.table(f"{SILVER}.series_catalog").alias("c")
    periods = bronze("pr_period").alias("p")
    df = (
        obs
        .join(catalog, F.col("c.series_id") == F.col("o.series_id"), "left")
        .join(periods, F.col("p.period_code") == F.col("o.period"), "left")
        .select(
            F.col("o.series_id"), F.col("o.year"), F.col("o.period"),
            F.col("p.period_name"),
            F.col("o.value"), F.col("o.footnote_codes"),
            F.col("c.sector_code"), F.col("c.sector_name"),
            F.col("c.class_code"), F.col("c.class_text"),
            F.col("c.measure_code"), F.col("c.measure_text"),
            F.col("c.duration_code"), F.col("c.duration_text"),
            F.col("c.seasonal"), F.col("c.series_title"),
        )
    )
    # Mapping coverage problems are warnings, not drops.
    return enforce(df, "productivity_observations", warn_rules=[
        ("series_mapped", F.col("series_title").isNotNull()),
        ("sector_mapped", F.col("sector_name").isNotNull()),
        ("period_mapped", F.col("period_name").isNotNull()),
    ])


# -------------------------------------------------------------- population

def build_population_annual():
    """One row per nation-year, population as a whole number."""
    df = (
        bronze("population_acs")
        .where(F.col("year").isNotNull())
        .select(
            "nation_id", "nation", "year",
            F.col("population").cast("bigint").alias("population"),
        )
    )
    return enforce(df, "population_annual", drop_rules=[
        ("valid_population", F.col("population").isNotNull())])


# --------------------------------------------------------------------- main

def main() -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER}")
    write(build_series_catalog(), "series_catalog")
    write(build_productivity_observations(), "productivity_observations")
    write(build_population_annual(), "population_annual")


main()
