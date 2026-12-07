from pyspark.sql import functions as F

LANDING_PATH = "/Volumes/workspace/transit_bronze/landing/telemetry"
SCHEMA_PATH = "/Volumes/workspace/transit_bronze/landing/_schema"
CHECKPOINT_PATH = "/Volumes/workspace/transit_bronze/landing/_checkpoints/bronze_telemetry"
TARGET_TABLE = "workspace.transit_bronze.raw_telemetry"

# 1. Read new JSON snapshots incrementally via Auto Loader
raw_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiLine", "true")
    .option("cloudFiles.schemaLocation", SCHEMA_PATH)
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .load(LANDING_PATH)
)

# 2. Project core columns and attach audit lineage metadata
bronze_df = raw_stream.select(
    F.col("id").alias("vehicle_id"),
    F.col("lineName").alias("route_name"),
    F.col("stationName").alias("current_stop_name"),
    F.col("destinationName").alias("destination"),
    F.col("timeToStation").alias("seconds_to_station"),
    F.col("timestamp").alias("raw_ping_timestamp"),
    F.col("_rescued_data"),
    F.current_timestamp().alias("_ingested_at"),
    F.col("_metadata.file_path").alias("source_file"),
)

# 3. Execute batch-mode micro-batch and stop cleanly
query = (
    bronze_df.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(TARGET_TABLE)
)

query.awaitTermination()
print(
    f"Bronze ingestion complete. Total rows in {TARGET_TABLE}: {spark.table(TARGET_TABLE).count()}"
)
