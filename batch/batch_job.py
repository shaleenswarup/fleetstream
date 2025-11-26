"""
Batch Processing Job for eCommerce Data

This script defines a batch processing job for backfilling historical eCommerce event
data into the lakehouse. It reads data from CSV or Parquet files stored in
object storage (e.g., S3), enforces the same schema used by the real-time
streaming pipeline, deduplicates records, and writes the cleaned data to
Delta Lake tables.

Usage:

```
spark-submit batch/batch_job.py --input-path s3://your-bucket/raw/historical_data/ \
    --output-path s3://your-bucket/silver/ecommerce_events/
```

The job can be orchestrated by Airflow or other schedulers to periodically
backfill or reprocess data as needed.
"""

from __future__ import annotations

import argparse
import logging
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col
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
    """Create a Spark session for batch processing.

    Args:
        app_name: The name of the Spark application.

    Returns:
        A SparkSession configured for batch processing with Delta support.
    """
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .getOrCreate()
    )

def get_event_schema() -> StructType:
    """Return the schema used for eCommerce events.

    This matches the schema defined in the streaming job to ensure consistency
    between real-time and batch processing.

    Returns:
        StructType defining the event schema.
    """
    return StructType([
        StructField("event_id", StringType(), False),
        StructField("order_id", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("product_id", StringType(), False),
        StructField("quantity", IntegerType(), False),
        StructField("price", DoubleType(), False),
        StructField("currency", StringType(), False),
        StructField("event_time", TimestampType(), False),
    ])

def read_input_data(spark: SparkSession, input_path: str) -> DataFrame:
    """Read historical event data from the specified input path.

    Args:
        spark: Active SparkSession.
        input_path: Path to the input data (supports wildcards).

    Returns:
        DataFrame containing raw events parsed using the defined schema.
    """
    schema = get_event_schema()
    logger.info("Reading input data from %s", input_path)
    # Try reading Parquet first; fallback to CSV
    try:
        df = spark.read.format("parquet").schema(schema).load(input_path)
    except Exception:
        df = spark.read.format("csv").option("header", "true").schema(schema).load(
            input_path
        )
    return df

def process_events(df: DataFrame) -> DataFrame:
    """Clean and deduplicate events.

    This function removes duplicate rows based on event_id and returns a DataFrame
    ready for writing to the lakehouse. Additional transformations (e.g., data
    quality checks) can be added here.

    Args:
        df: Raw events DataFrame.

    Returns:
        Cleaned DataFrame with duplicates removed.
    """
    logger.info("Cleaning and deduplicating %d rows", df.count())
    cleaned = df.dropDuplicates(["event_id"])
    return cleaned

def write_to_delta(df: DataFrame, output_path: str) -> None:
    """Write the cleaned DataFrame to Delta Lake.

    Args:
        df: Cleaned DataFrame.
        output_path: Destination path for the Delta table.
    """
    logger.info("Writing cleaned data to Delta at %s", output_path)
    df.write.format("delta").mode("append").save(output_path)

def main() -> None:
    """Main entry point for the batch job.

    Parses command-line arguments, reads input data, cleans it, and writes it
    to Delta Lake.
    """
    parser = argparse.ArgumentParser(description="Batch backfill for eCommerce events.")
    parser.add_argument(
        "--input-path", required=True, help="Path to historical input data (CSV/Parquet)."
    )
    parser.add_argument(
        "--output-path", required=True, help="Destination path for cleaned Delta output."
    )
    args = parser.parse_args()

    spark = create_spark_session("ecommerce-batch-job")
    raw_df = read_input_data(spark, args.input_path)
    cleaned_df = process_events(raw_df)
    write_to_delta(cleaned_df, args.output_path)
    spark.stop()

if __name__ == "__main__":
    main()
