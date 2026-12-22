-- Gold Q1: mean and (sample) standard deviation of the annual US population
-- across 2013-2018 inclusive, from ACS 1-year estimates.
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_gold.population_stats_2013_2018
COMMENT 'Mean and sample standard deviation of annual US population, 2013-2018 inclusive.'
AS
SELECT
  avg(population) AS mean_population,
  stddev(population) AS stddev_population,
  count(*) AS n_years
FROM workspace.bls_silver.population_annual
WHERE year BETWEEN 2013 AND 2018;