-- Silver: one clean row per series-year-period observation. Deduplicated across
-- the pr.data files (a series-year-period present in both pr.data.0.Current and
-- pr.data.1.AllData resolves to the Current file's value), joined to the decoded
-- catalog. Mapping coverage problems surface as warnings, not dropped rows.
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_silver.productivity_observations (
  CONSTRAINT series_mapped EXPECT (series_title IS NOT NULL),
  CONSTRAINT sector_mapped EXPECT (sector_name IS NOT NULL),
  CONSTRAINT period_mapped EXPECT (period_name IS NOT NULL)
)
COMMENT 'Clean BLS productivity observations with decoded labels; deduplicated across pr.data files.'
AS
WITH ranked AS (
  SELECT
    series_id,
    year,
    period,
    value,
    footnote_codes,
    source_file,
    ROW_NUMBER() OVER (
      PARTITION BY series_id, year, period
      ORDER BY CASE WHEN source_file = 'pr.data.0.Current' THEN 0 ELSE 1 END, source_file
    ) AS rn
  FROM workspace.bls_bronze.pr_data
)
SELECT
  o.series_id,
  o.year,
  o.period,
  p.period_name,
  o.value,
  o.footnote_codes,
  c.sector_code,
  c.sector_name,
  c.class_code,
  c.class_text,
  c.measure_code,
  c.measure_text,
  c.duration_code,
  c.duration_text,
  c.seasonal,
  c.series_title
FROM ranked o
LEFT JOIN workspace.bls_silver.series_catalog c ON c.series_id = o.series_id
LEFT JOIN workspace.bls_bronze.pr_period p ON p.period_code = o.period
WHERE o.rn = 1;