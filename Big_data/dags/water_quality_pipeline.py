from datetime import datetime, timedelta
from airflow import DAG
from water_common import spark_task, postgres_task

default_args = {"owner": "water_quality_team", "retries": 1,
                "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="water_quality_pipeline",
    default_args=default_args,
    description="Bronze -> Silver -> Gold -> export PostgreSQL (Grafana)",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["water_quality"],
) as dag:
    bronze = spark_task("bronze_batch", "write_bronze_hudi.py")
    silver = spark_task("silver_batch", "write_silver_hudi.py")
    gold = spark_task("gold_batch", "write_gold_hudi.py")
    silver_rt = spark_task("silver_realtime", "write_realtime_silver.py")
    gold_rt = spark_task("gold_realtime", "write_realtime_gold.py")
    export = spark_task("export_gold_csv", "export_gold_csv.py")
    charger = postgres_task("charger_postgres")

    bronze >> silver >> gold >> silver_rt >> gold_rt >> export >> charger