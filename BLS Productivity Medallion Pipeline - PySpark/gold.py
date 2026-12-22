"""Gold layer for the BLS Productivity & Costs medallion — PySpark implementation.

DataFrame-API twin of the Spark Declarative Pipeline's
transformations/gold/*.sql. Fully separate from the SQL pipeline:

* reads workspace.bls_pyspark_silver (written by silver.py), never bls_silver,
* writes workspace.bls_pyspark_gold, never the pipeline's bls_gold,
* lives outside the pipeline's transformations/** glob.

One table per analytical question, logic implemented once:

1. population_stats_2013_2018 — mean and (sample) standard deviation of the
   annual US population across 2013-2018 inclusive.
2. series_best_year — for every series_id, the year with the largest summed
   quarterly value (Q01-Q04), with human-readable labels. The sum is rounded to
   6 decimals before ranking (values carry one decimal) so floating-point
   accumulation noise cannot fabricate a winner; exact ties resolve to the
   earliest year deterministically.
3. prs30006032_q01_population — Q01 values of PRS30006032 (Hours worked for
   the Manufacturing sector, % change from previous quarter) per year, left
   joined to that year's US population where available (population covers
   2013-2024 except 2020, so other years show NULL).

Run after bronze.py and silver.py. Spark Connect compatible; `spark` comes from
the notebook or job-task runtime. NOT YET EXECUTED — stored as the alternative
implementation.
"""

from pyspark.sql import Window, functions as F

SILVER = "workspace.bls_pyspark_silver"
GOLD = "workspace.bls_pyspark_gold"


def silver(name: str):
    return spark.table(f"{SILVER}.{name}")


def write(df, name: str) -> None:
    (df.write.mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{GOLD}.{name}"))
    print(f"[gold.{name}] wrote {spark.table(f'{GOLD}.{name}').count()} rows")


# ----------------------------------------------------------------- question 1

def build_population_stats_2013_2018():
    """Mean and sample stddev of US population, 2013-2018 inclusive."""
    return (
        silver("population_annual")
        .where(F.col("year").between(2013, 2018))
        .agg(
            F.avg("population").alias("mean_population"),
            F.stddev_samp("population").alias("stddev_population"),
            F.count(F.lit(1)).alias("n_years"),
        )
    )


# ----------------------------------------------------------------- question 2

def build_series_best_year():
    """Best year per series: largest rounded quarterly sum, earliest year on ties."""
    yearly = (
        silver("productivity_observations")
        .where(F.col("period").isin("Q01", "Q02", "Q03", "Q04"))  # Q05 is an annual average, not a quarter
        .groupBy("series_id", "year")
        .agg(F.round(F.sum("value"), 6).alias("yearly_total"))
    )
    best_rank = Window.partitionBy("series_id").orderBy(
        F.col("yearly_total").desc(), F.col("year").asc())
    best = (
        yearly.withColumn("__rn", F.row_number().over(best_rank))
        .where(F.col("__rn") == 1)
        .drop("__rn")
        .alias("r")
    )
    catalog = silver("series_catalog").alias("c")
    return (
        best.join(catalog, F.col("c.series_id") == F.col("r.series_id"), "left")
        .select(
            F.col("r.series_id"),
            F.col("r.year").alias("best_year"),
            F.col("r.yearly_total").alias("best_year_total_value"),
            F.col("c.series_title"),
            F.col("c.sector_name"),
            F.col("c.measure_text"),
            F.col("c.duration_text"),
        )
    )


# ----------------------------------------------------------------- question 3

def build_prs30006032_q01_population():
    """PRS30006032 Q01 value per year, left joined to that year's population."""
    obs = (
        silver("productivity_observations")
        .where((F.col("series_id") == "PRS30006032") & (F.col("period") == "Q01"))
        .alias("o")
    )
    pop = silver("population_annual").alias("p")
    return (
        obs.join(pop, F.col("p.year") == F.col("o.year"), "left")
        .select(
            F.col("o.series_id"),
            F.col("o.period"),
            F.col("o.year"),
            F.col("o.series_title"),
            F.col("o.value").alias("percent_change_from_previous_quarter"),
            F.col("p.population").alias("us_population"),
        )
    )


# ----------------------------------------------------------------------- main

def main() -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD}")
    write(build_population_stats_2013_2018(), "population_stats_2013_2018")
    write(build_series_best_year(), "series_best_year")
    write(build_prs30006032_q01_population(), "prs30006032_q01_population")
    print("\nQ1 answer — mean and sample stddev of US population 2013-2018:")
    spark.table(f"{GOLD}.population_stats_2013_2018").show(truncate=False)


main()
