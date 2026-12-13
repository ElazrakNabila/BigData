
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

default_args = {
    "owner": "water_quality_team",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5)
}

with DAG(
    dag_id="daily_water_quality_report",
    default_args=default_args,
    description="Daily Water Quality Report using Spark and Hudi",
    schedule_interval="@daily",
    start_date=datetime(2026, 12, 5),
    catchup=False,
    tags=["water_quality", "daily_report"]
) as dag:

    generate_report = DockerOperator(
        task_id="generate_daily_report",
        image="local-pyspark:3.5.1",
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
	auto_remove="success",       
	mount_tmp_dir=False,
        network_mode="water-quality-net",
        mounts=[
            Mount(
                source="/run/desktop/mnt/host/c/Users/hp/Desktop/Big_data",
                target="/workspace",
                type="bind"
            )
        ],
        environment={
            "MINIO_ACCESS_KEY": "minioadmin",
            "MINIO_SECRET_KEY": "minioadmin123"
        },
        command=[
            "/opt/spark/bin/spark-submit",
            "--master", "local[*]",
            "--jars",
            "/workspace/jars/hudi-spark3.5-bundle_2.12-1.0.2.jar,/workspace/jars/hadoop-aws-3.3.4.jar,/workspace/jars/aws-java-sdk-bundle-1.12.262.jar",
            "/workspace/scripts/daily_water_report.py"
        ]
    )
