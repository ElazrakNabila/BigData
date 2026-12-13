
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, countDistinct

spark = (
    SparkSession.builder
    .appName("Validate-Realtime-Gold")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ACCESS_KEY", "minioadmin"))
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_SECRET_KEY", "minioadmin123"))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

path = "s3a://gold/realtime_water_quality_gold"
df = spark.read.format("hudi").load(path)

print("\n===== REALTIME GOLD VALIDATION =====")
print("TOTAL ROWS:", df.count())
print("COLUMNS:", df.columns)

print("\n===== QUALITY STATUS =====")
df.groupBy("quality_status").count().show()

print("\n===== ALERT DISTRIBUTION =====")
df.groupBy("alert").count().show()

print("\n===== SENSOR DISTRIBUTION =====")
df.groupBy("sensor_id").count().show()

print("\n===== DISTINCT SENSORS =====")
print(df.select(countDistinct("sensor_id")).first()[0])

print("\n===== MISSING VALUES =====")
for column in ["record_id", "sensor_id", "quality_index", "quality_status", "alert"]:
    missing = df.filter(col(column).isNull()).count()
    print(column, ":", missing)

print("\n===== QUALITY INDEX RANGE =====")
df.selectExpr(
    "min(quality_index) as min_quality_index",
    "max(quality_index) as max_quality_index",
    "avg(quality_index) as average_quality_index"
).show()

print("\n===== SAMPLE DATA =====")
df.select(
    "sensor_id",
    "timestamp",
    "ph",
    "Turbidity",
    "Sulfate",
    "quality_index",
    "quality_status",
    "alert"
).show(10, truncate=False)

print("\n===== VALIDATION FINISHED =====")
spark.stop()
