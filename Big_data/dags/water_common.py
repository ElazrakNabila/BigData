import os
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

JARS = ",".join(f"/workspace/jars/{j}" for j in [
    "hudi-spark3.5-bundle_2.12-1.0.2.jar",
    "hadoop-aws-3.3.4.jar",
    "aws-java-sdk-bundle-1.12.262.jar",
    "spark-sql-kafka-0-10_2.12-3.5.1.jar",
    "kafka-clients-3.4.1.jar",
    "commons-pool2-2.11.1.jar",
    "spark-token-provider-kafka-0-10_2.12-3.5.1.jar",
])


def _mount():
    return Mount(source=os.environ["HOST_PROJECT_DIR"], target="/workspace", type="bind")


def spark_task(task_id, script):
    """Lance un script Spark dans un conteneur local-pyspark."""
    return DockerOperator(
        task_id=task_id,
        image="local-pyspark:3.5.1",
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        auto_remove="success",
        mount_tmp_dir=False,
        network_mode="water-quality-net",
        mounts=[_mount()],
        environment={"MINIO_ACCESS_KEY": "minioadmin", "MINIO_SECRET_KEY": "minioadmin123"},
        command=["/opt/spark/bin/spark-submit", "--master", "local[*]",
                 "--conf", "spark.serializer=org.apache.spark.serializer.KryoSerializer",
                 "--jars", JARS, f"/workspace/scripts/{script}"],
    )


def postgres_task(task_id):
    """Charge data/gold_export.csv dans la table gold_realtime de PostgreSQL."""
    sql = ("DROP TABLE IF EXISTS gold_realtime; CREATE TABLE gold_realtime ("
           "record_id text, sensor_id text, ts timestamp, ph real, turbidity real, "
           "sulfate real, anomaly boolean, quality_index real, quality_status text, alert text);")
    copy = "\\copy gold_realtime FROM '/workspace/data/gold_export.csv' CSV HEADER"
    return DockerOperator(
        task_id=task_id,
        image="postgres:16",
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        auto_remove="success",
        mount_tmp_dir=False,
        network_mode="water-quality-net",
        mounts=[_mount()],
        environment={"PGPASSWORD": "eau"},
        command=["sh", "-c",
                 f'psql -h postgres -U eau -d eau -c "{sql}" && '
                 f'psql -h postgres -U eau -d eau -c "{copy}"'],
    )