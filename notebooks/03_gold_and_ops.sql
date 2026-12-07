CREATE OR REPLACE TABLE workspace.transit_gold.fct_route_performance_hourly
CLUSTER BY (observation_hour, route_name) AS
SELECT
    date_trunc('hour', ping_timestamp_utc) AS observation_hour,
    route_name,
    COUNT(DISTINCT vehicle_id) AS active_vehicles,
    ROUND(AVG(seconds_to_station) / 60.0, 2) AS avg_delay_minutes,
    ROUND(
        PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY seconds_to_station) / 60.0,
        2
    ) AS p95_delay_minutes,
    COUNT_IF(delay_category = 'Severe Delay (>15 min)') AS severe_incident_count
FROM workspace.transit_silver.vehicle_positions
GROUP BY 1, 2;
