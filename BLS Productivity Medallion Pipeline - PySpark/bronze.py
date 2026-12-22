"""Bronze layer for the BLS Productivity & Costs medallion — PySpark implementation.

DataFrame-API twin of the Spark Declarative Pipeline's
transformations/bronze/*.sql. The two approaches are deliberately separate:

* reads the same raw UC Volume sources (/Volumes/workspace/bls/raw_productivity
  and .../raw_population),
* writes to workspace.bls_pyspark_bronze (never the pipeline's bls_bronze),
* lives outside the pipeline's transformations/** glob, so the SQL pipeline can
  never pick it up as source.

Data quality mirrors pipeline expectations: a rule listed in drop_rules removes
violating rows; warn_rules only report. A NULL predicate (e.g. period IN (...)
with a NULL period) counts as a violation. Blank trailing lines in BLS files
parse as all-null rows and are caught by the non-null key rules.

Spark Connect compatible (serverless / Standard): DataFrame API only, no RDD,
no JVM access; source file names come from _metadata.file_name. `spark` is
provided by the notebook or job-task runtime. Run order: bronze.py, then
silver.py, then gold.py. NOT YET EXECUTED — stored as the alternative
implementation.
"""

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

RAW_DIR = "/Volumes/workspace/bls/raw_productivity"
RAW_POP_DIR = "/Volumes/workspace/bls/raw_population"
BRONZE = "workspace.bls_pyspark_bronze"


def read_tab(file_glob: str, n_cols: int) -> DataFrame:
    """Read one tab-delimited BLS file with an explicit all-string schema.

    The explicit schema is the expected schema: no type inference, so fixed-width
    padding, blank lines and unexpected columns can never change column meaning.
    lineSep is CRLF because BLS files use Windows line endings.
    """
    schema = StructType([StructField(f"_c{i}", StringType()) for i in range(n_cols)])
    return (
        spark.read.format("csv")
        .option("sep", "\t")
        .option("header", "false")
        .option("lineSep", "\r\n")
        .schema(schema)
        .load(f"{RAW_DIR}/{file_glob}")
    )


def enforce(df: DataFrame, table: str, drop_rules, warn_rules=()) -> DataFrame:
    """Emulate pipeline expectations in plain PySpark.

    drop_rules / warn_rules are (name, Column) pairs where the Column is a
    boolean predicate that must hold. NULL predicates count as violations.
    Both rule kinds are counted and logged in one pass; only drop_rules filter.
    """
    drop_rules = [(n, F.coalesce(c, F.lit(False))) for n, c in drop_rules]
    warn_rules = [(n, F.coalesce(c, F.lit(False))) for n, c in warn_rules]
    if not drop_rules and not warn_rules:
        return df
    counts = df.agg(
        *[F.sum(F.when(~c, F.lit(1)).otherwise(F.lit(0))).alias(n)
          for n, c in drop_rules + warn_rules]
    ).first()
    for name, _ in drop_rules:
        print(f"[bronze.{table}] expectation {name}: {counts[name] or 0} violating rows dropped")
    for name, _ in warn_rules:
        print(f"[bronze.{table}] expectation {name}: {counts[name] or 0} violating rows kept (warn only)")
    keep = F.lit(True)
    for _, rule in drop_rules:
        keep = keep & rule
    return df.where(keep)


def write(df: DataFrame, name: str) -> None:
    """Idempotent full refresh: overwrite table and schema, then report row count."""
    (df.write.mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{BRONZE}.{name}"))
    print(f"[bronze.{name}] wrote {spark.table(f'{BRONZE}.{name}').count()} rows")


# ---------------------------------------------------------------- observations

def build_pr_data() -> DataFrame:
    """All observations from every pr.data.* file (Current + AllData).

    source_file is kept so silver can deduplicate overlapping keys, preferring
    pr.data.0.Current for the freshest revised value.
    """
    df = read_tab("pr.data.*", 5).select(
        F.trim("_c0").alias("series_id"),
        F.trim("_c1").cast("int").alias("year"),
        F.trim("_c2").alias("period"),
        F.trim("_c3").cast("double").alias("value"),
        F.trim("_c4").alias("footnote_codes"),
        F.col("_metadata.file_name").alias("source_file"),
    )
    return enforce(
        df, "pr_data",
        drop_rules=[
            ("valid_series_id", F.col("series_id").isNotNull()),
            ("valid_year", F.col("year").isNotNull()),
            ("valid_period", F.col("period").isin("Q01", "Q02", "Q03", "Q04", "Q05")),
        ],
        warn_rules=[("value_present", F.col("value").isNotNull())],
    )


# ------------------------------------------------------------------ series cat

def build_pr_series() -> DataFrame:
    """Series catalog: 13 columns, series_id is the primary key."""
    df = read_tab("pr.series", 13).select(
        F.trim("_c0").alias("series_id"),
        F.trim("_c1").alias("sector_code"),
        F.trim("_c2").alias("class_code"),
        F.trim("_c3").alias("measure_code"),
        F.trim("_c4").alias("duration_code"),
        F.trim("_c5").alias("seasonal"),
        F.trim("_c6").alias("base_year"),
        F.trim("_c7").alias("footnote_codes"),
        F.trim("_c8").alias("series_title"),
        F.trim("_c9").cast("int").alias("begin_year"),
        F.trim("_c10").alias("begin_period"),
        F.trim("_c11").cast("int").alias("end_year"),
        F.trim("_c12").alias("end_period"),
    )
    return enforce(df, "pr_series", drop_rules=[
        ("valid_series_id", F.col("series_id").isNotNull())])


# ------------------------------------------------------------- mapping tables

def _mapping(file_name: str, table: str, n_cols: int, code_col: str, columns) -> DataFrame:
    """Generic mapping-file build: apply the trimmed/cast column list, then
    enforce a non-null primary code."""
    df = read_tab(file_name, n_cols).select(*columns)
    return enforce(df, table, drop_rules=[
        (f"valid_{code_col}", F.col(code_col).isNotNull())])


def build_pr_sector() -> DataFrame:
    return _mapping("pr.sector", "pr_sector", 5, "sector_code", [
        F.trim("_c0").alias("sector_code"), F.trim("_c1").alias("sector_name"),
        F.trim("_c2").alias("display_level"), F.trim("_c3").alias("selectable"),
        F.trim("_c4").cast("int").alias("sort_sequence"),
    ])


def build_pr_class() -> DataFrame:
    return _mapping("pr.class", "pr_class", 5, "class_code", [
        F.trim("_c0").alias("class_code"), F.trim("_c1").alias("class_text"),
        F.trim("_c2").alias("display_level"), F.trim("_c3").alias("selectable"),
        F.trim("_c4").cast("int").alias("sort_sequence"),
    ])


def build_pr_duration() -> DataFrame:
    return _mapping("pr.duration", "pr_duration", 5, "duration_code", [
        F.trim("_c0").alias("duration_code"), F.trim("_c1").alias("duration_text"),
        F.trim("_c2").alias("display_level"), F.trim("_c3").alias("selectable"),
        F.trim("_c4").cast("int").alias("sort_sequence"),
    ])


def build_pr_measure() -> DataFrame:
    return _mapping("pr.measure", "pr_measure", 5, "measure_code", [
        F.trim("_c0").alias("measure_code"), F.trim("_c1").alias("measure_text"),
        F.trim("_c2").alias("display_level"), F.trim("_c3").alias("selectable"),
        F.trim("_c4").cast("int").alias("sort_sequence"),
    ])


def build_pr_period() -> DataFrame:
    return _mapping("pr.period", "pr_period", 3, "period_code", [
        F.trim("_c0").alias("period_code"),
        F.trim("_c1").alias("period_abbr"),
        F.trim("_c2").alias("period_name"),
    ])


def build_pr_seasonal() -> DataFrame:
    return _mapping("pr.seasonal", "pr_seasonal", 2, "seasonal_code", [
        F.trim("_c0").alias("seasonal_code"),
        F.trim("_c1").alias("seasonal_text"),
    ])


def build_pr_footnote() -> DataFrame:
    return _mapping("pr.footnote", "pr_footnote", 2, "footnote_code", [
        F.trim("_c0").alias("footnote_code"),
        F.trim("_c1").alias("footnote_text"),
    ])


# ---------------------------------------------------------------- population

_POP_SCHEMA = StructType([
    StructField("data", ArrayType(StructType([
        StructField("Nation ID", StringType()),
        StructField("Nation", StringType()),
        StructField("Year", StringType()),
        StructField("Population", StringType()),
    ])))
])


def build_population_acs() -> DataFrame:
    """US national population from the Data USA (ACS B01003) JSON response.

    Explicit schema = expected schema; the data array is exploded to one row
    per nation-year. JSON numbers land as strings because the schema says so,
    then are trimmed and cast.
    """
    recs = (
        spark.read.format("json")
        .option("multiLine", "true")
        .schema(_POP_SCHEMA)
        .load(f"{RAW_POP_DIR}/")
        .select(F.explode("data").alias("rec"))
    )
    df = recs.select(
        F.trim(F.col("rec")["Nation ID"]).alias("nation_id"),
        F.trim(F.col("rec")["Nation"]).alias("nation"),
        F.trim(F.col("rec")["Year"]).cast("int").alias("year"),
        F.trim(F.col("rec")["Population"]).cast("double").alias("population"),
    )
    return enforce(df, "population_acs", drop_rules=[
        ("valid_year", F.col("year").isNotNull()),
        ("valid_population", F.col("population").isNotNull()),
    ])


# ----------------------------------------------------------------------- main

def main() -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {BRONZE}")
    write(build_pr_data(), "pr_data")
    write(build_pr_series(), "pr_series")
    write(build_pr_sector(), "pr_sector")
    write(build_pr_class(), "pr_class")
    write(build_pr_duration(), "pr_duration")
    write(build_pr_measure(), "pr_measure")
    write(build_pr_period(), "pr_period")
    write(build_pr_seasonal(), "pr_seasonal")
    write(build_pr_footnote(), "pr_footnote")
    write(build_population_acs(), "population_acs")


main()
