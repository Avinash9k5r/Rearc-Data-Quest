-- Bronze: raw BLS measure-code mapping (pr.measure).
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_bronze.pr_measure (
  CONSTRAINT valid_measure_code EXPECT (measure_code IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Raw BLS measure-code mapping from pr.measure.'
AS
SELECT
  trim(_c0) AS measure_code,
  trim(_c1) AS measure_text,
  trim(_c2) AS display_level,
  trim(_c3) AS selectable,
  CAST(trim(_c4) AS INT) AS sort_sequence
FROM read_files(
  '/Volumes/workspace/bls/raw_productivity/pr.measure',
  format => 'csv', sep => '\t', header => false, lineSep => '\r\n',
  inferColumnTypes => false
);