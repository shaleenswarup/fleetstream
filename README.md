# FleetStream Project

## Overview
FleetStream is a production‑grade data engineering platform for processing real‑time and batch data streams in the eCommerce domain. It is built on a modern lakehouse architecture using Kafka, Spark Structured Streaming, Delta Lake, Airflow, and Terraform.

This repository contains an end‑to‑end pipeline that ingests eCommerce event data from Kafka, enforces schema, performs real‑time aggregations, stores raw and processed data in a lakehouse, and orchestrates batch backfills and monitoring.

## Architecture
The pipeline is organized into the following layers:

- **Ingestion Layer**: Kafka topics receive JSON events from eCommerce systems (orders, customer interactions, product updates). Topics are partitioned by event type.
- **Streaming Processing**: Spark Structured Streaming jobs consume Kafka topics, parse and validate events, deduplicate using watermarks, and compute sliding‑window metrics (e.g., total revenue and order counts). Processed data is written to the Bronze, Silver, and Gold layers in Delta Lake.
- **Batch Processing**: Historical files (CSV/Parquet) in cloud storage can be backfilled using Spark batch jobs orchestrated by Airflow. The same transformations used in streaming are applied for consistency.
- **Lakehouse Storage**: Data is stored in three stages:
  - *Bronze*: Raw ingested events.
  - *Silver*: Cleaned, typed, and deduplicated events.
  - *Gold*: Aggregated business metrics such as revenue per product per hour, user activity summaries, and inventory stats.
- **Orchestration**: Airflow DAGs schedule batch jobs, data quality checks via Great Expectations, and manage the dependencies between tasks.
- **Monitoring & Alerting**: Prometheus and Grafana monitor Kafka lag, Spark job health, and data quality alerts. Slack/Email notifications are sent on failure.
- **Infrastructure-as-Code**: Terraform modules provision AWS resources like MSK (Kafka), EMR for Spark, S3 for storage, MWAA for Airflow, and IAM roles.

A text‑based architecture diagram:

```
ECommerce Apps → Kafka (MSK) → Spark Streaming → Delta Lake (Bronze → Silver → Gold) → Query Engines (Athena, Redshift)
                                  ↑
                        Airflow orchestrated batch backfills & data quality
Monitoring: Prometheus & Grafana      IaC: Terraform (MSK, EMR, MWAA, S3)
```

## Repository Structure
- `streaming/`: Real‑time streaming jobs. Includes:
  - `streaming_job.py`: Example pipeline for fleet telemetry.
  - `ecommerce_streaming_job.py`: Streaming job for eCommerce events with schema enforcement, windowed aggregations, and Delta Lake output.
- `batch/`: Batch processing jobs for historical/backfill data (to be implemented).
- `dags/`: Airflow DAG definitions for orchestrating streaming & batch workflows.
- `infrastructure/terraform/`: Terraform configuration for deploying the required AWS infrastructure.
- `data_quality/`: Great Expectations configurations and tests.
- `README.md`: Project overview and setup instructions.

## Setup Instructions
1. **Prerequisites**
   - Python 3.8 or later.
   - Java 8+ and Spark 3.x.
   - Access to an AWS account for infrastructure deployment.
   - Kafka cluster (e.g., MSK) with topics for eCommerce events.
2. **Local Development**
   - Clone this repository:
     ```
     git clone https://github.com/shaleenswarup/fleetstream.git
     ```
   - Install dependencies:
     ```
     pip install -r streaming/requirements.txt
     ```
   - Set environment variables for Kafka servers and Delta output paths:
     ```
     export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
     export KAFKA_TOPIC=ecommerce-events
     export DELTA_OUTPUT_PATH=/path/to/lakehouse/gold/ecommerce_metrics
     export DELTA_CHECKPOINT_PATH=/path/to/lakehouse/checkpoints/ecommerce_metrics
     ```
   - Run the streaming job:
     ```
     spark-submit streaming/ecommerce_streaming_job.py
     ```
3. **Deploying Infrastructure**
   - Navigate to `infrastructure/terraform` and initialize:
     ```
     terraform init
     terraform plan
     terraform apply
     ```
   - This will provision Kafka (MSK), EMR clusters, S3 buckets, and Airflow.
4. **Orchestration & Monitoring**
   - Deploy Airflow DAGs from the `dags/` directory into MWAA or your Airflow environment.
   - Configure Prometheus and Grafana dashboards using the provided sample configs (not included yet).

## Contributing
Contributions are welcome! Please open issues or pull requests for improvements or additional features such as batch job implementations, advanced anomaly detection, or CI/CD enhancements.
