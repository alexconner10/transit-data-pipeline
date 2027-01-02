from pyspark.sql import functions as F

WEATHER_LANDING = "/Volumes/workspace/transit_bronze/landing/weather"
WEATHER_SCHEMA = "/Volumes/workspace/transit_bronze/landing/_schema_weather"
WEATHER_CHECKPOINT = "/Volumes/workspace/transit_bronze/landing/_checkpoints/bronze_weather"
BRONZE_WEATHER_TABLE = "workspace.transit_bronze.raw_weather"
SILVER_WEATHER_TABLE = "workspace.transit_silver.london_weather_hourly"

# 1. Bronze: Incremental Auto Loader ingestion
raw_weather_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", WEATHER_SCHEMA)
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .load(WEATHER_LANDING)
)

bronze_weather_df = raw_weather_stream.select(
    F.col("latitude"),
    F.col("longitude"),
    F.col("current"),
    F.col("_rescued_data"),
    F.current_timestamp().alias("_ingested_at"),
    F.col("_metadata.file_path").alias("source_file"),
)

query = (
    bronze_weather_df.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", WEATHER_CHECKPOINT)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(BRONZE_WEATHER_TABLE)
)
query.awaitTermination()

# 2. Silver: Flatten & aggregate to hourly grain
silver_weather_df = (
    spark.table(BRONZE_WEATHER_TABLE)
    .select(
        F.date_trunc("hour", F.to_timestamp("current.time")).alias("observation_hour"),
        F.col("current.temperature_2m").cast("double").alias("temperature_c"),
        F.col("current.precipitation").cast("double").alias("precipitation_mm"),
        F.col("current.rain").cast("double").alias("rain_mm"),
        F.col("current.wind_speed_10m").cast("double").alias("wind_speed_kmh"),
        F.col("current.weather_code").cast("int").alias("weather_code"),
    )
    .groupBy("observation_hour")
    .agg(
        F.round(F.avg("temperature_c"), 2).alias("temperature_c"),
        F.round(F.max("precipitation_mm"), 2).alias("precipitation_mm"),
        F.round(F.max("rain_mm"), 2).alias("rain_mm"),
        F.round(F.avg("wind_speed_kmh"), 2).alias("wind_speed_kmh"),
        F.max("weather_code").alias("weather_code"),
    )
)

(
    silver_weather_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(SILVER_WEATHER_TABLE)
)

print(
    f"Loaded {spark.table(BRONZE_WEATHER_TABLE).count()} Bronze weather rows "
    f"and {spark.table(SILVER_WEATHER_TABLE).count()} hourly Silver rows."
)