-- Bronze: raw BLS Productivity & Costs observations from every pr.data.* file
-- in the raw volume. Tab-delimited, fixed-width padded text; fields trimmed and
-- typed here. Data quality on the way in: rows missing keys or with an unknown
-- period are dropped; missing values are tracked as warnings.
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_bronze.pr_data (
  CONSTRAINT valid_series_id EXPECT (series_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_year EXPECT (year IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_period EXPECT (period IN ('Q01','Q02','Q03','Q04','Q05')) ON VIOLATION DROP ROW,
  CONSTRAINT value_present EXPECT (value IS NOT NULL)
)
COMMENT 'Raw observations from all BLS pr.data.* files (pr.data.0.Current + pr.data.1.AllData).'
AS
SELECT
  trim(_c0) AS series_id,
  CAST(trim(_c1) AS INT) AS year,
  trim(_c2) AS period,
  CAST(trim(_c3) AS DOUBLE) AS value,
  trim(_c4) AS footnote_codes,
  _metadata.file_name AS source_file
FROM read_files(
  '/Volumes/workspace/bls/raw_productivity/',
  format => 'csv', sep => '\t', header => false, lineSep => '\r\n',
  inferColumnTypes => false,
  fileNamePattern => 'pr.data.*'
);