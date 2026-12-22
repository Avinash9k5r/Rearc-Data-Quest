-- Gold Q3: for series PRS30006032 (Hours worked for the Manufacturing sector,
-- % change from previous quarter), the Q01 value for every year, left joined to
-- that year's US population where available (population covers 2013+ except 2020,
-- so earlier years and 2020 show NULL).
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_gold.prs30006032_q01_population
COMMENT 'PRS30006032 Q01 values per year with that year''s US population where available.'
AS
SELECT
  o.series_id,
  o.period,
  o.year,
  o.series_title,
  o.value AS percent_change_from_previous_quarter,
  p.population AS us_population
FROM workspace.bls_silver.productivity_observations o
LEFT JOIN workspace.bls_silver.population_annual p ON p.year = o.year
WHERE o.series_id = 'PRS30006032'
  AND o.period = 'Q01';