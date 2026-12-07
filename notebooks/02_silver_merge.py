from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE_TABLE = "workspace.transit_bronze.raw_telemetry"
SILVER_TABLE = "workspace.transit_silver.vehicle_positions"

# 1. Initialize Silver Delta table with Liquid Clustering
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
        vehicle_id STRING NOT NULL,
        route_name STRING NOT NULL,
        current_stop_name STRING,
        destination STRING,
        seconds_to_station INT,
        ping_timestamp_utc TIMESTAMP NOT NULL,
        delay_category STRING,
        source_file STRING,
        updated_at TIMESTAMP
    )
    USING DELTA
    CLUSTER BY (route_name, ping_timestamp_utc)
""")

# 2. Incremental Watermark: read only Bronze rows ingested since the last Silver run
last_processed_ts = spark.sql(
    f"SELECT COALESCE(MAX(updated_at), TIMESTAMP '1970-01-01 00:00:00') FROM {SILVER_TABLE}"
).collect()[0][0]

bronze_incremental = spark.table(BRONZE_TABLE).filter(
    F.col("_ingested_at") > F.lit(last_processed_ts)
)

# 3. Cast types and filter out invalid records
cleaned_df = (
    bronze_incremental.filter(
        F.col("vehicle_id").isNotNull() & F.col("route_name").isNotNull()
    )
    .withColumn("seconds_to_station", F.col("seconds_to_station").cast("int"))
    .withColumn("ping_timestamp_utc", F.to_timestamp("raw_ping_timestamp"))
    .filter(F.col("ping_timestamp_utc").isNotNull())
)

# 4. Deduplicate within the incoming batch on composite key (vehicle_id, ping_timestamp_utc)
dedup_window = Window.partitionBy("vehicle_id", "ping_timestamp_utc").orderBy(
    F.col("seconds_to_station").asc_nulls_last()
)

staged_updates = (
    cleaned_df.withColumn("rn", F.row_number().over(dedup_window))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .withColumn(
        "delay_category",
        F.when(F.col("seconds_to_station") > 900, "Severe Delay (>15 min)")
        .when(F.col("seconds_to_station") > 300, "Moderate Delay (5-15 min)")
        .otherwise("On Time / Normal"),
    )
    .withColumn("updated_at", F.current_timestamp())
    .select(
        "vehicle_id",
        "route_name",
        "current_stop_name",
        "destination",
        "seconds_to_station",
        "ping_timestamp_utc",
        "delay_category",
        "source_file",
        "updated_at",
    )
)

# 5. Atomic Idempotent Upsert (MERGE INTO)
silver_delta = DeltaTable.forName(spark, SILVER_TABLE)

(
    silver_delta.alias("target")
    .merge(
        staged_updates.alias("source"),
        "target.vehicle_id = source.vehicle_id AND target.ping_timestamp_utc = source.ping_timestamp_utc",
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

print(
    f"Silver MERGE complete. Total deduplicated rows in {SILVER_TABLE}: {spark.table(SILVER_TABLE).count()}"
)