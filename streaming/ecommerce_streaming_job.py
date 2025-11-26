"""
Module: ecommerce_streaming_job

This module defines a Spark Structured Streaming application for processing
real-time eCommerce event data. It reads JSON-encoded events from a Kafka topic,
validates and enforces schema, performs basic aggregations (such as total
sales per window and order counts), and writes results to a Delta Lake
format for downstream analytics. The code follows high coding standards
including type hints, docstrings, modular design, and logging.

The expected input schema includes the following fields:
- event_id (string): Unique identifier for the event.
- order_id (string): Unique identifier for the order.
- user_id (string): Identifier for the user placing the order.
- product_id (string): Identifier for the product purchased.
- quantity (integer): Number of product units purchased.
- price (double): Price per unit of the product.
- currency (string): Currency code (e.g., USD).
- event_time (timestamp): Timestamp when the event occurred.

Aggregations compute total revenue and order counts per product over a
sliding window.
"""

from __future__ import annotations

import logging
import os
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    window,
    sum as _sum,
    count as _count,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    TimestampType,
)

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_spark_session(app_name: str) -> SparkSession:
    """Create or get a SparkSession with Delta support.

    Args:
        app_name: Name of the Spark application.

    Returns:
        A configured SparkSession instance.
    """
    logger.info("Creating Spark session with app name '%s'", app_name)
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    return spark

def get_event_schema() -> StructType:
    """Define the schema for incoming eCommerce events.

    Returns:
        A StructType representing the expected event schema.
    """
    return StructType([
        StructField("event_id", StringType(), nullable=False),
        StructField("order_id", StringType(), nullable=False),
        StructField("user_id", StringType(), nullable=False),
        StructField("product_id", StringType(), nullable=False),
        StructField("quantity", IntegerType(), nullable=False),
        StructField("price", DoubleType(), nullable=False),
        StructField("currency", StringType(), nullable=False),
        StructField("event_time", TimestampType(), nullable=False),
    ])

def read_kafka_stream(
    spark: SparkSession, *, kafka_bootstrap_servers: str, topic: str
) -> DataFrame:
    """Read streaming data from Kafka.

    Args:
        spark: The active SparkSession.
        kafka_bootstrap_servers: Kafka bootstrap servers (comma-separated host:port).
        topic: Name of the Kafka topic to subscribe to.

    Returns:
        A DataFrame representing the raw Kafka stream.
    """
    logger.info("Subscribing to Kafka topic '%s'", topic)
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .load()
    )

def parse_events(raw_df: DataFrame, schema: StructType) -> DataFrame:
    """Parse the JSON event payload into columns based on the provided schema.

    Args:
        raw_df: Raw DataFrame from Kafka with 'value' column containing JSON strings.
        schema: The schema to enforce on the parsed JSON.

    Returns:
        A DataFrame with columns defined by the schema and proper types.
    """
    logger.info("Parsing event payloads according to schema")
    json_df = raw_df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")
    return json_df

def aggregate_events(events_df: DataFrame) -> DataFrame:
    """Aggregate events to compute total revenue and order counts per product.

    This function applies a watermark to handle late data and then groups
    events by a sliding window and product_id, computing the sum of
    revenue (quantity * price) and the count of orders.

    Args:
        events_df: Parsed DataFrame of events.

    Returns:
        A DataFrame with aggregated metrics per product per window.
    """
    logger.info("Applying watermark and performing aggregations")
    # Add revenue column for convenience
    events_with_revenue = events_df.withColumn(
        "revenue", col("quantity") * col("price")
    )
    aggregated = (
        events_with_revenue.withWatermark("event_time", "10 minutes")
        .groupBy(
            window(col("event_time"), "5 minutes", "1 minute"),
            col("product_id"),
        )
        .agg(
            _sum("revenue").alias("total_revenue"),
            _count("order_id").alias("order_count"),
        )
        .withColumn("window_start", col("window").start)
        .withColumn("window_end", col("window").end)
        .drop("window")
    )
    return aggregated

def write_to_delta(
    df: DataFrame,
    *,
    output_path: str,
    checkpoint_path: str,
    output_mode: str = "append",
    processing_time: str = "1 minute",
) -> None:
    """Write the streaming DataFrame to Delta Lake.

    Args:
        df: The DataFrame to write.
        output_path: S3 or file system path where Delta tables will be stored.
        checkpoint_path: Path for storing checkpoints.
        output_mode: Output mode for the streaming query (default 'append').
        processing_time: Trigger interval for micro-batches.
    """
    logger.info(
        "Starting write stream to Delta at %s with checkpoint %s",
        output_path,
        checkpoint_path,
    )
    query = (
        df.writeStream.format("delta")
        .outputMode(output_mode)
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime=processing_time)
        .start(output_path)
    )
    query.awaitTermination()

def main() -> None:
    """Entry point for the eCommerce streaming job.

    Environment variables are used for configuration:
    - KAFKA_BOOTSTRAP_SERVERS: Kafka bootstrap servers.
    - KAFKA_TOPIC: Kafka topic to subscribe to.
    - DELTA_OUTPUT_PATH: Destination path for Delta tables.
    - DELTA_CHECKPOINT_PATH: Checkpoint location for streaming query.

    The function initializes the Spark session, reads events from Kafka,
    parses and aggregates them, and writes the results to Delta.
    """
    kafka_bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC", "ecommerce-events")
    delta_output_path = os.getenv("DELTA_OUTPUT_PATH", "s3://your-bucket/gold/ecommerce_metrics/")
    delta_checkpoint_path = os.getenv(
        "DELTA_CHECKPOINT_PATH", "s3://your-bucket/checkpoints/ecommerce_metrics/"
    )

    spark = create_spark_session("ecommerce-streaming-job")

    # Read raw data from Kafka
    raw_stream = read_kafka_stream(
        spark,
        kafka_bootstrap_servers=kafka_bootstrap_servers,
        topic=topic,
    )

    # Parse JSON events
    schema = get_event_schema()
    events_df = parse_events(raw_stream, schema)

    # Aggregate metrics
    aggregated_df = aggregate_events(events_df)

    # Write aggregated metrics to Delta
    write_to_delta(
        aggregated_df,
        output_path=delta_output_path,
        checkpoint_path=delta_checkpoint_path,
        output_mode="append",
        processing_time="1 minute",
    )

if __name__ == "__main__":
    main()
