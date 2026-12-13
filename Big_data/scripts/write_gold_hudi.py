import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count, when, col, round

access_key = os.getenv("MINIO_ACCESS_KEY")
secret_key = os.getenv("MINIO_SECRET_KEY")

if not access_key or not secret_key:
    raise ValueError("MinIO credentials are missing")

spark = (
    SparkSession.builder
    .appName("WaterQuality-Gold")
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

# Lecture de Silver
df = spark.read.format("hudi").load("s3a://silver/water_quality_hudi")

print("Nombre de lignes Silver:", df.count())

# Calcul des indicateurs globaux
gold_df = df.agg(
    count("*").alias("total_samples"),
    round(avg("ph"), 2).alias("average_ph"),
    round(avg("Sulfate"), 2).alias("average_sulfate"),
    round(avg("Trihalomethanes"), 2).alias("average_trihalomethanes"),
    round(avg("Hardness"), 2).alias("average_hardness"),
    round(avg("Solids"), 2).alias("average_solids"),
    round(avg("Conductivity"), 2).alias("average_conductivity"),
    round(avg("Organic_carbon"), 2).alias("average_organic_carbon"),
    round(avg("Turbidity"), 2).alias("average_turbidity"),
    round(
        avg(when(col("Potability") == 1, 1.0).otherwise(0.0)) * 100, 2
    ).alias("potable_percentage")
)

gold_df.show(truncate=False)

# Ajout d'une cle pour Hudi
gold_df = gold_df.withColumn("record_id", col("total_samples").cast("string"))

# Ecriture dans Gold
(
    gold_df.write.format("hudi")
    .options(
        **{
            "hoodie.table.name": "water_quality_gold",
            "hoodie.datasource.write.recordkey.field": "record_id",
            "hoodie.datasource.write.precombine.field": "record_id",
            "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
            "hoodie.datasource.write.operation": "insert"
        }
    )
    .mode("overwrite")
    .save("s3a://gold/water_quality_hudi")
)

print("GOLD: Ecriture terminee avec succes!")

spark.stop()
