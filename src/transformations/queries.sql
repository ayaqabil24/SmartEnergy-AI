-- SmartEnergy AI. Each named query becomes a temporary view and a Gold Parquet table.

-- name: observations_by_period
SELECT period_order, period, count(*) AS observations,
       count_if(size(rejection_reasons) = 0) AS accepted,
       count_if(size(rejection_reasons) > 0) AS rejected
FROM classified_observations
GROUP BY period_order, period
ORDER BY period_order;

-- name: quality_by_period_section
SELECT period_order, period, section, count(*) AS observations,
       count_if(size(rejection_reasons) = 0) AS accepted,
       count_if(size(rejection_reasons) > 0) AS rejected,
       round(100.0D * count_if(size(rejection_reasons) = 0) / count(*), 6) AS quality_pct
FROM classified_observations
GROUP BY period_order, period, section
ORDER BY period_order, section;

-- name: electricity_trend
-- Keep the complete calendar so LAG cannot bridge a missing period.
WITH series AS (
  SELECT p.expected_order AS period_order, p.expected_period AS period,
         o.value AS consumption_million_kwh
  FROM chronological_periods p
  LEFT JOIN accepted_observations o
    ON p.expected_order = o.period_order AND o.indicator_id = 'r35' AND o.unit = 'million_kwh'
), comparisons AS (
  SELECT *, lag(consumption_million_kwh) OVER (ORDER BY period_order) AS previous_million_kwh
  FROM series
)
SELECT *, consumption_million_kwh - previous_million_kwh AS change_million_kwh,
       100.0 * try_divide(consumption_million_kwh - previous_million_kwh, previous_million_kwh) AS change_pct
FROM comparisons
ORDER BY period_order;

-- name: dam_analytics
-- r45 is the published aggregate. r46–r49 are the four individual dams.
SELECT o.indicator_id AS dam_id, o.indicator_normalized AS dam_name, o.period_order, o.period,
       o.value AS fill_pct, r.value AS historical_fill_pct,
       o.value - r.value AS gap_to_reference_pp
FROM accepted_observations o
LEFT JOIN historical_reference r ON o.indicator_id = r.indicator_id AND r.unit = 'pct'
  AND r.quality = 'valid' AND r.value BETWEEN 0 AND 100
WHERE o.indicator_id IN ('r46', 'r47', 'r48', 'r49') AND o.unit = 'pct'
ORDER BY dam_id, period_order;

-- name: dam_trend_and_ranking
WITH comparisons AS (
  SELECT *, lag(fill_pct) OVER w AS previous_fill_pct,
            lag(period_order) OVER w AS previous_period_order
  FROM dam_analytics
  WINDOW w AS (PARTITION BY dam_id ORDER BY period_order)
)
SELECT dam_id, dam_name, period_order, period, fill_pct, historical_fill_pct, gap_to_reference_pp,
       CASE WHEN period_order - previous_period_order = 1 THEN fill_pct - previous_fill_pct END AS change_pp,
       dense_rank() OVER (PARTITION BY period_order ORDER BY fill_pct DESC) AS fill_rank
FROM comparisons
ORDER BY period_order, fill_rank, dam_id;

-- name: dam_summary
SELECT dam_id, dam_name, count(*) AS observations,
       min(fill_pct) AS min_fill_pct, max(fill_pct) AS max_fill_pct, avg(fill_pct) AS mean_fill_pct
FROM dam_analytics
GROUP BY dam_id, dam_name
ORDER BY dam_id;

-- name: dam_attention
-- Illustrative filters, not operational thresholds. Critical < 20%; low [20%, 40%).
SELECT dam_id, dam_name, period_order, period, fill_pct,
       CASE WHEN fill_pct < 20 THEN 'critical_illustrative' ELSE 'low_illustrative' END AS attention_level
FROM dam_analytics
WHERE fill_pct < 40
ORDER BY period_order, fill_pct, dam_id;

-- name: dam_feature_distributions
WITH long_format AS (
  SELECT feature, value FROM dam_analytics
  UNPIVOT INCLUDE NULLS (value FOR feature IN (fill_pct, historical_fill_pct, gap_to_reference_pp))
)
SELECT feature, count(value) AS observations, count(DISTINCT value) AS distinct_values,
       min(value) AS minimum, round(avg(value), 9) AS mean, max(value) AS maximum,
       round(stddev_samp(value), 9) AS sample_stddev,
       transform(percentile(value, array(0.25D, 0.5D, 0.75D)), v -> round(v, 9)) AS quartiles
FROM long_format GROUP BY feature ORDER BY feature;

-- name: dam_feature_correlations
SELECT count(*) AS observations,
       round(corr(fill_pct, historical_fill_pct), 9) AS fill_with_reference,
       round(corr(fill_pct, gap_to_reference_pp), 9) AS fill_with_gap,
       round(corr(historical_fill_pct, gap_to_reference_pp), 9) AS reference_with_gap
FROM dam_analytics;
