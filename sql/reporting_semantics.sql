CREATE OR REPLACE TABLE workspace.airline_ops.dim_source_month AS
SELECT DISTINCT _source_month AS source_month
FROM workspace.airline_ops.gold_airline_monthly
WHERE _source_month IS NOT NULL;

CREATE VIEW IF NOT EXISTS workspace.airline_ops.airline_reliability_metrics
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
source: workspace.airline_ops.gold_airline_monthly
dimensions:
  - name: source_month
    expr: _source_month
  - name: airline_code
    expr: airline_code
measures:
  - name: cancellation_rate
    expr: SUM(cancelled_flights) / NULLIF(SUM(scheduled_flights), 0)
    comment: Share of scheduled flights that were cancelled.
$$;

SELECT source_month, ROUND(100 * MEASURE(cancellation_rate), 2) AS cancellation_pct
FROM workspace.airline_ops.airline_reliability_metrics
GROUP BY source_month
ORDER BY source_month;
