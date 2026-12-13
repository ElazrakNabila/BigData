
from datetime import datetime
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import count, avg, min, max


spark = (
    SparkSession.builder
    .appName("DailyWaterQualityReport")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.format("hudi").load(
    "s3a://gold/realtime_water_quality_gold"
)

summary = df.select(
    count("*").alias("total_readings"),
    avg("quality_index").alias("average_quality_index"),
    min("quality_index").alias("minimum_quality_index"),
    max("quality_index").alias("maximum_quality_index")
).first()

statuses = df.groupBy("quality_status").count().collect()
alerts = df.groupBy("alert").count().collect()
sensors = df.groupBy("sensor_id").count().collect()

report = [
    "===== DAILY WATER QUALITY REPORT =====",
    f"Date: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
    f"Total readings: {summary['total_readings']}",
    f"Average quality index: {summary['average_quality_index']}",
    f"Minimum quality index: {summary['minimum_quality_index']}",
    f"Maximum quality index: {summary['maximum_quality_index']}",
    "",
    "===== STATUS DISTRIBUTION ====="
]

for row in statuses:
    report.append(f"{row['quality_status']}: {row['count']}")

report.append("")
report.append("===== ALERT DISTRIBUTION =====")

for row in alerts:
    report.append(f"{row['alert']}: {row['count']}")

report.append("")
report.append("===== SENSOR DISTRIBUTION =====")

for row in sensors:
    report.append(f"{row['sensor_id']}: {row['count']}")

os.makedirs("/workspace/reports", exist_ok=True)

filename = datetime.now().strftime(
    "/workspace/reports/water_quality_%Y%m%d.txt"
)

with open(filename, "w", encoding="utf-8") as file:
    file.write("\n".join(report))

print("\n".join(report))
print(f"\nReport saved to: {filename}")

spark.stop()
