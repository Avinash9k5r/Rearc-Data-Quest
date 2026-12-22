-- Bronze: raw BLS sector-code mapping (pr.sector).
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_bronze.pr_sector (
  CONSTRAINT valid_sector_code EXPECT (sector_code IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Raw BLS sector-code mapping from pr.sector.'
AS
SELECT
  trim(_c0) AS sector_code,
  trim(_c1) AS sector_name,
  trim(_c2) AS display_level,
  trim(_c3) AS selectable,
  CAST(trim(_c4) AS INT) AS sort_sequence
FROM read_files(
  '/Volumes/workspace/bls/raw_productivity/pr.sector',
  format => 'csv', sep => '\t', header => false, lineSep => '\r\n',
  inferColumnTypes => false
);