-- Bronze: raw BLS period-code mapping (pr.period).
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_bronze.pr_period (
  CONSTRAINT valid_period_code EXPECT (period_code IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Raw BLS period-code mapping from pr.period.'
AS
SELECT
  trim(_c0) AS period_code,
  trim(_c1) AS period_abbr,
  trim(_c2) AS period_name
FROM read_files(
  '/Volumes/workspace/bls/raw_productivity/pr.period',
  format => 'csv', sep => '\t', header => false, lineSep => '\r\n',
  inferColumnTypes => false
);