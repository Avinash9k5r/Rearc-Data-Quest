-- Silver: the BLS series catalog decoded with human-readable labels from the
-- mapping files (sector, class, measure, duration, seasonal). One row per series.
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_silver.series_catalog (
  CONSTRAINT series_id_present EXPECT (series_id IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'BLS series catalog with decoded sector, class, measure, duration and seasonal labels.'
AS
SELECT
  s.series_id,
  s.sector_code,
  sec.sector_name,
  s.class_code,
  cl.class_text,
  s.measure_code,
  m.measure_text,
  s.duration_code,
  d.duration_text,
  s.seasonal,
  se.seasonal_text,
  s.base_year,
  s.footnote_codes AS series_footnote_codes,
  s.series_title,
  s.begin_year,
  s.begin_period,
  s.end_year,
  s.end_period
FROM workspace.bls_bronze.pr_series s
LEFT JOIN workspace.bls_bronze.pr_sector sec ON sec.sector_code = s.sector_code
LEFT JOIN workspace.bls_bronze.pr_class cl ON cl.class_code = s.class_code
LEFT JOIN workspace.bls_bronze.pr_measure m ON m.measure_code = s.measure_code
LEFT JOIN workspace.bls_bronze.pr_duration d ON d.duration_code = s.duration_code
LEFT JOIN workspace.bls_bronze.pr_seasonal se ON se.seasonal_code = s.seasonal;