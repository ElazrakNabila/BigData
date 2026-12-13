import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

access_key = os.getenv("MINIO_ACCESS_KEY")
secret_key = os.getenv("MINIO_SECRET_KEY")

if not access_key or not secret_key:
    raise ValueError("MinIO credentials are missing")

spark = (
    SparkSession.builder
    .appName("WaterQuality-Silver")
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

# 1. Lecture de Bronze depuis MinIO
df = spark.read.format("hudi").load("s3a://bronze/water_quality_hudi")

print("Lignes Bronze:", df.count())

# 2. Suppression des doublons
df = df.dropDuplicates(["record_id"])

# 3. Remplacement des valeurs manquantes par la mediane
columns_to_clean = ["ph", "Sulfate", "Trihalomethanes"]

for column in columns_to_clean:
    median_value = df.approxQuantile(column, [0.5], 0.01)[0]

    if median_value is not None:
        df = df.fillna({column: median_value})
        print(f"{column} - mediane: {median_value}")

# 4. Verification
print("Lignes Silver:", df.count())

for column in columns_to_clean:
    missing = df.filter(col(column).isNull()).count()
    print(f"{column} - valeurs manquantes: {missing}")

# 5. Ecriture de Silver dans MinIO avec Hudi
(
    df.write.format("hudi")
    .options(
        **{
            "hoodie.table.name": "water_quality_silver",
            "hoodie.datasource.write.recordkey.field": "record_id",
            "hoodie.datasource.write.precombine.field": "record_id",
            "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
            "hoodie.datasource.write.operation": "insert"
        }
    )
    .mode("overwrite")
    .save("s3a://silver/water_quality_hudi")
)

print("SILVER: Ecriture terminee avec succes!")

spark.stop()
