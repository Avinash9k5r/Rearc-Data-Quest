-- Bronze: raw BLS duration-code mapping (pr.duration).
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_bronze.pr_duration (
  CONSTRAINT valid_duration_code EXPECT (duration_code IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Raw BLS duration-code mapping from pr.duration.'
AS
SELECT
  trim(_c0) AS duration_code,
  trim(_c1) AS duration_text,
  trim(_c2) AS display_level,
  trim(_c3) AS selectable,
  CAST(trim(_c4) AS INT) AS sort_sequence
FROM read_files(
  '/Volumes/workspace/bls/raw_productivity/pr.duration',
  format => 'csv', sep => '\t', header => false, lineSep => '\r\n',
  inferColumnTypes => false
);