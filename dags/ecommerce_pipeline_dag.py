"""
Airflow DAG to orchestrate FleetStream eCommerce data pipeline.

This DAG schedules streaming and batch tasks for multiple data sources:
- order_stream: streaming ingestion of order events
- click_stream: streaming ingestion of user click events
- inventory_stream: streaming ingestion of inventory updates
- batch_backfill: batch backfill job for historical data
- data_quality_checks: run data validation checks

"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


def run_order_stream():
    """Run the order streaming job."""
    # TODO: implement actual call to start order streaming job (e.g. via Spark submit or job API)
    print("Running order streaming job...")


def run_click_stream():
    """Run the click streaming job."""
    print("Running click streaming job...")


def run_inventory_stream():
    """Run the inventory streaming job."""
    print("Running inventory streaming job...")


def run_batch_backfill():
    """Run the batch backfill job."""
    print("Running batch backfill job...")


def run_data_quality_checks():
    """Run data quality checks using Great Expectations or similar."""
    print("Running data quality checks...")


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": datetime(2025, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="fleetstream_ecommerce_pipeline",
    default_args=default_args,
    schedule_interval="@hourly",
    catchup=False,
    description="Orchestrates eCommerce streaming and batch pipelines",
) as dag:
    order_stream_task = PythonOperator(
        task_id="order_stream",
        python_callable=run_order_stream,
    )

    click_stream_task = PythonOperator(
        task_id="click_stream",
        python_callable=run_click_stream,
    )

    inventory_stream_task = PythonOperator(
        task_id="inventory_stream",
        python_callable=run_inventory_stream,
    )

    batch_backfill_task = PythonOperator(
        task_id="batch_backfill",
        python_callable=run_batch_backfill,
    )

    data_quality_task = PythonOperator(
        task_id="data_quality_checks",
        python_callable=run_data_quality_checks,
    )

    # Set task dependencies: run streaming jobs in parallel, then batch backfill, then data quality checks
    [order_stream_task, click_stream_task, inventory_stream_task] >> batch_backfill_task >> data_quality_task
