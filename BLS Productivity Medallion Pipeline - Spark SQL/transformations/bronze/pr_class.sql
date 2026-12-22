-- Bronze: raw BLS class-code mapping (pr.class).
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_bronze.pr_class (
  CONSTRAINT valid_class_code EXPECT (class_code IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Raw BLS class-code mapping from pr.class.'
AS
SELECT
  trim(_c0) AS class_code,
  trim(_c1) AS class_text,
  trim(_c2) AS display_level,
  trim(_c3) AS selectable,
  CAST(trim(_c4) AS INT) AS sort_sequence
FROM read_files(
  '/Volumes/workspace/bls/raw_productivity/pr.class',
  format => 'csv', sep => '\t', header => false, lineSep => '\r\n',
  inferColumnTypes => false
);