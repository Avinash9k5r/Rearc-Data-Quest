-- Bronze: raw BLS series catalog (pr.series). One row per time series with its
-- component codes, title and coverage window. series_id is the primary key.
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_bronze.pr_series (
  CONSTRAINT valid_series_id EXPECT (series_id IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Raw BLS series catalog from pr.series.'
AS
SELECT
  trim(_c0) AS series_id,
  trim(_c1) AS sector_code,
  trim(_c2) AS class_code,
  trim(_c3) AS measure_code,
  trim(_c4) AS duration_code,
  trim(_c5) AS seasonal,
  trim(_c6) AS base_year,
  trim(_c7) AS footnote_codes,
  trim(_c8) AS series_title,
  CAST(trim(_c9) AS INT) AS begin_year,
  trim(_c10) AS begin_period,
  CAST(trim(_c11) AS INT) AS end_year,
  trim(_c12) AS end_period
FROM read_files(
  '/Volumes/workspace/bls/raw_productivity/pr.series',
  format => 'csv', sep => '\t', header => false, lineSep => '\r\n',
  inferColumnTypes => false
);