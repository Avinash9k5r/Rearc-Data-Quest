-- Bronze: raw BLS footnote-code mapping (pr.footnote).
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_bronze.pr_footnote (
  CONSTRAINT valid_footnote_code EXPECT (footnote_code IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Raw BLS footnote-code mapping from pr.footnote.'
AS
SELECT
  trim(_c0) AS footnote_code,
  trim(_c1) AS footnote_text
FROM read_files(
  '/Volumes/workspace/bls/raw_productivity/pr.footnote',
  format => 'csv', sep => '\t', header => false, lineSep => '\r\n',
  inferColumnTypes => false
);