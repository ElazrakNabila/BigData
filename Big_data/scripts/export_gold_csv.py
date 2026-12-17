import os
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("ExportGold")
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

df = spark.read.format("hudi").load("s3a://gold/realtime_water_quality_gold")
cols = ["record_id", "sensor_id", "timestamp", "ph", "Turbidity", "Sulfate",
        "anomaly", "quality_index", "quality_status", "alert"]
df.select(*cols).toPandas().to_csv("/workspace/data/gold_export.csv", index=False)
print("EXPORT OK:", df.count(), "lignes")
spark.stop()