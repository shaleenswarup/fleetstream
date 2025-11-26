from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from delta import DeltaTable

spark = (
    SparkSession.builder
    .appName("fleetstream-telemetry")
    .config("spark.sql.streaming.schemaInference", "false")
    .getOrCreate()
)

# Kafka input
df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "fleet-telemetry")
    .load()
)

# Define schema
schema = """
    event_id STRING,
    vehicle_id STRING,
    timestamp TIMESTAMP,
    speed DOUBLE,
    fuel_level DOUBLE,
    engine_temp DOUBLE,
    lat DOUBLE,
    lon DOUBLE
"""

json_df = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

# Clean & dedupe
clean_df = (
    json_df
    .withWatermark("timestamp", "10 minutes")
    .dropDuplicates(["event_id"])
)

# Business-level gold metric
agg_df = (
    clean_df
    .groupBy(
        window("timestamp", "5 minutes"), 
        "vehicle_id"
    )
    .agg(
        avg("speed").alias("avg_speed"),
        avg("fuel_level").alias("avg_fuel"),
        avg("engine_temp").alias("avg_engine_temp")
    )
    .withColumn("window_start", col("window").start)
    .withColumn("window_end", col("window").end)
    .drop("window")
)

query = (
    agg_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "s3://your-bucket/checkpoints/agg/")
    .start("s3://your-bucket/gold/fleet_metrics/")
)

query.awaitTermination()
