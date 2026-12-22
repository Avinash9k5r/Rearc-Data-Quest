-- Silver: one row per nation-year with US total population as a whole number.
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_silver.population_annual (
  CONSTRAINT valid_year EXPECT (year IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_population EXPECT (population IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Annual US national population from ACS 1-year estimates (Data USA, table B01003).'
AS
SELECT
  nation_id,
  nation,
  year,
  CAST(population AS BIGINT) AS population
FROM workspace.bls_bronze.population_acs
WHERE year IS NOT NULL;