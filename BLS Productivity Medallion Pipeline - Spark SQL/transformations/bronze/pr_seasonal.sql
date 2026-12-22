-- Bronze: raw BLS seasonal-code mapping (pr.seasonal).
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_bronze.pr_seasonal (
  CONSTRAINT valid_seasonal_code EXPECT (seasonal_code IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Raw BLS seasonal-code mapping from pr.seasonal.'
AS
SELECT
  trim(_c0) AS seasonal_code,
  trim(_c1) AS seasonal_text
FROM read_files(
  '/Volumes/workspace/bls/raw_productivity/pr.seasonal',
  format => 'csv', sep => '\t', header => false, lineSep => '\r\n',
  inferColumnTypes => false
);