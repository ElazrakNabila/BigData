
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, lit, round as spark_round,
    avg, count, sum as spark_sum
)

spark = (
    SparkSession.builder
    .appName("RealtimeWaterQualityGold")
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

# 1. Lire les donnees Silver en temps reel
silver_path = "s3a://silver/realtime_water_quality_hudi"
df = spark.read.format("hudi").load(silver_path)

# 2. Calculer les indicateurs de qualite
# pH : reference 6.5 - 8.5
# Turbidity : objectif de reference < 1
# Sulfate : valeur guide 250

df = (
    df
    .withColumn(
        "ph_score",
        when(col("ph").isNull(), lit(0.0))
        .when((col("ph") >= 6.5) & (col("ph") <= 8.5), lit(100.0))
        .otherwise(lit(0.0))
    )
    .withColumn(
        "turbidity_score",
        when(col("Turbidity").isNull(), lit(0.0))
        .when(col("Turbidity") < 1, lit(100.0))
        .otherwise(lit(0.0))
    )
    .withColumn(
        "sulfate_score",
        when(col("Sulfate").isNull(), lit(0.0))
        .when(col("Sulfate") <= 250, lit(100.0))
        .otherwise(lit(0.0))
    )
)

# 3. Quality Index sur 100
df = df.withColumn(
    "quality_index",
    spark_round(
        (col("ph_score") + col("turbidity_score") + col("sulfate_score")) / 3,
        2
    )
)

# 4. Classification
df = df.withColumn(
    "quality_status",
    when(col("quality_index") >= 80, "GOOD")
    .when(col("quality_index") >= 50, "MODERATE")
    .otherwise("POOR")
)

# 5. Alertes
df = df.withColumn(
    "alert",
    when(
        (col("anomaly") == True) |
        (col("quality_status") == "POOR"),
        "ALERT"
    ).otherwise("NO_ALERT")
)

# 6. Garder les resultats utiles
gold = df.select(
    "record_id",
    "sensor_id",
    "timestamp",
    "ph",
    "Turbidity",
    "Sulfate",
    "anomaly",
    "quality_index",
    "quality_status",
    "alert"
)

# 7. Ecriture dans une nouvelle table Gold
gold_path = "s3a://gold/realtime_water_quality_gold"

(
    gold.write.format("hudi")
    .option("hoodie.table.name", "realtime_water_quality_gold")
    .option("hoodie.table.type", "COPY_ON_WRITE")
    .option("hoodie.datasource.write.table.type", "COPY_ON_WRITE")
    .option("hoodie.datasource.write.operation", "upsert")
    .option("hoodie.datasource.write.recordkey.field", "record_id")
    .option("hoodie.datasource.write.precombine.field", "timestamp")
    .option(
        "hoodie.datasource.write.keygenerator.class",
        "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
    )
    .mode("append")
    .save(gold_path)
)

print("===== REALTIME GOLD CREATED =====")
print("Total readings:", gold.count())

gold.groupBy("quality_status", "alert").count().show()
gold.select(
    "sensor_id", "ph", "Turbidity", "Sulfate",
    "quality_index", "quality_status", "alert"
).show(20, truncate=False)

spark.stop()
