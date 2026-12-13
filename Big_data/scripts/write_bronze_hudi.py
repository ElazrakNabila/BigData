import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import monotonically_increasing_id

# MinIO credentials
access_key = os.getenv("MINIO_ACCESS_KEY")
secret_key = os.getenv("MINIO_SECRET_KEY")

if not access_key or not secret_key:
    raise ValueError("MINIO_ACCESS_KEY et MINIO_SECRET_KEY doivent etre definis")

# Spark + Hudi
spark = (
    SparkSession.builder
    .appName("WaterQuality-Bronze")
    .config("spark.jars", "/workspace/jars/hudi-spark3.5-bundle_2.12-1.0.2.jar")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", access_key)
    .config("spark.hadoop.fs.s3a.secret.key", secret_key)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

# Lecture du dataset original
df = spark.read.option("header", True).option("inferSchema", True).csv(
    "/workspace/data/water_potability.csv"
)

# Ajout d'une cle technique pour Hudi
df = df.withColumn("record_id", monotonically_increasing_id().cast("string"))

print("Nombre de lignes:", df.count())
print("Colonnes:", df.columns)

# Ecriture dans MinIO - Bronze
(
    df.write.format("hudi")
    .options(
        **{
            "hoodie.table.name": "water_quality_bronze",
            "hoodie.datasource.write.recordkey.field": "record_id",
            "hoodie.datasource.write.precombine.field": "record_id",
            "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
            "hoodie.datasource.write.operation": "insert"
        }
    )
    .mode("overwrite")
    .save("s3a://bronze/water_quality_hudi")
)

print("BRONZE: Ecriture terminee avec succes!")

spark.stop()
