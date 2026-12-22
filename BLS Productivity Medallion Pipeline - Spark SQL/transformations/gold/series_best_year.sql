-- Gold Q2: for every series_id, the best year = the year with the largest sum of
-- value across its quarters (Q01-Q04; the Q05 annual average is not a quarter).
-- The sum is rounded to 6 decimals before ranking: values carry one decimal, so
-- this only neutralizes floating-point accumulation noise and lets exact ties
-- resolve deterministically to the earliest year. Carries human-readable labels
-- (series title, sector, measure, duration) so the rows are understandable
-- without BLS code knowledge.
CREATE OR REFRESH MATERIALIZED VIEW workspace.bls_gold.series_best_year
COMMENT 'For every BLS series, the year with the largest summed quarterly value, with readable labels.'
AS
WITH yearly AS (
  SELECT
    series_id,
    year,
    round(sum(value), 6) AS yearly_total
  FROM workspace.bls_silver.productivity_observations
  WHERE period IN ('Q01','Q02','Q03','Q04')
  GROUP BY series_id, year
),
ranked AS (
  SELECT
    series_id,
    year,
    yearly_total,
    ROW_NUMBER() OVER (
      PARTITION BY series_id
      ORDER BY yearly_total DESC, year ASC
    ) AS rn
  FROM yearly
)
SELECT
  r.series_id,
  r.year AS best_year,
  r.yearly_total AS best_year_total_value,
  c.series_title,
  c.sector_name,
  c.measure_text,
  c.duration_text
FROM ranked r
LEFT JOIN workspace.bls_silver.series_catalog c ON c.series_id = r.series_id
WHERE r.rn = 1;