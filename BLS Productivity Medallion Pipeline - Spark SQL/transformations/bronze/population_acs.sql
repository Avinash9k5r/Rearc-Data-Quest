-- Bronze: raw US national population from the Data USA API response of the
-- Census ACS 1-year estimates (table B01003). The JSON document (single object
-- with a data array) landed in workspace.bls.raw_population; explode to one row
-- per nation-year. Keys and population must be present on the way in.
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_bronze.population_acs (
  CONSTRAINT valid_year EXPECT (year IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_population EXPECT (population IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Raw US national population from ACS 1-year estimates (Data USA, table B01003).'
AS
SELECT
  trim(rec['Nation ID']) AS nation_id,
  trim(rec['Nation']) AS nation,
  CAST(rec['Year'] AS INT) AS year,
  CAST(rec['Population'] AS DOUBLE) AS population
FROM (
  SELECT explode(data) AS rec
  FROM read_files(
    '/Volumes/workspace/bls/raw_population/',
    format => 'json', multiLine => true
  )
);