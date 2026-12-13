import os
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Validate-Gold")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ACCESS_KEY"))
    .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_SECRET_KEY"))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

df = spark.read.format("hudi").load("s3a://gold/water_quality_hudi")

print("GOLD ROWS:", df.count())
print("GOLD COLUMNS:", df.columns)
df.show(truncate=False)

spark.stop()
