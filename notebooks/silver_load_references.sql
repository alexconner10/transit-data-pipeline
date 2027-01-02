-- 1. Bus Stops Dimension
CREATE OR REPLACE TABLE workspace.transit_silver.dim_stops AS
SELECT
    *,
    current_timestamp() AS _loaded_at
FROM read_files(
    '/Volumes/workspace/transit_bronze/landing/reference/bus-stops.csv',
    format => 'csv',
    header => true,
    inferSchema => true
);

-- 2. Bus Route Sequences (Bridge / Ordering Table)
CREATE OR REPLACE TABLE workspace.transit_silver.dim_route_sequences AS
SELECT
    *,
    current_timestamp() AS _loaded_at
FROM read_files(
    '/Volumes/workspace/transit_bronze/landing/reference/bus-sequences.csv',
    format => 'csv',
    header => true,
    inferSchema => true
);

-- 3. Historical Annual Route Ridership (16 years, tidy long format)
CREATE OR REPLACE TABLE workspace.transit_silver.dim_route_ridership_history AS
SELECT
    CAST(fiscal_year AS STRING) AS fiscal_year,
    CAST(route_name AS STRING) AS route_name,
    CAST(annual_boardings AS BIGINT) AS annual_boardings,
    CAST(bus_km_operated AS BIGINT) AS bus_km_operated,
    CAST(weeks_period AS STRING) AS weeks_period,
    current_timestamp() AS _loaded_at
FROM read_files(
    '/Volumes/workspace/transit_bronze/landing/reference/dim_route_ridership_history.csv',
    format => 'csv',
    header => true,
    inferSchema => true
);