from datetime import datetime

from airflow import DAG

from spark.common.spark_common import spark_submit_task

with DAG(
        dag_id="pg_to_s3",
        start_date=datetime(2026, 3, 25),
        schedule=None,
        catchup=False,
        tags=["spark", "marts"],
) as dag:
    build_items_mart = spark_submit_task(
        task_id="build_orders_mart",
        application="/opt/airflow/spark/jobs/pg_to_s3_transfer.py",
        dag=dag,
    )
