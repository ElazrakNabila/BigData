from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when, concat_ws
from pyspark.sql.types import *

spark = (
    SparkSession.builder
    .appName("WaterQualityRealtimeHudi")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("ph", DoubleType()),
    StructField("Hardness", DoubleType()),
    StructField("Solids", DoubleType()),
    StructField("Chloramines", DoubleType()),
    StructField("Sulfate", DoubleType()),
    StructField("Conductivity", DoubleType()),
    StructField("Organic_carbon", DoubleType()),
    StructField("Trihalomethanes", DoubleType()),
    StructField("Turbidity", DoubleType()),
    StructField("timestamp", StringType()),
    StructField("sensor_id", StringType()),
    StructField("anomaly", BooleanType())
])

raw = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9094")
    .option("subscribe", "qualite_eau")
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

processed = (
    raw.select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn(
        "status",
        when(col("anomaly") == True, "ANOMALY").otherwise("NORMAL")
    )
    .withColumn("record_id", concat_ws("_", col("sensor_id"), col("timestamp")))
)

path = "s3a://silver/realtime_water_quality_hudi"

(
    processed.write.format("hudi")
    .option("hoodie.table.name", "realtime_water_quality")
    .option("hoodie.datasource.write.table.type", "COPY_ON_WRITE")
    .option("hoodie.datasource.write.operation", "upsert")
    .option("hoodie.datasource.write.recordkey.field", "record_id")
    .option("hoodie.datasource.write.precombine.field", "timestamp")
    .option("hoodie.datasource.write.keygenerator.class", "org.apache.hudi.keygen.NonpartitionedKeyGenerator")
    .mode("append")
    .save(path)
)

print("Realtime data saved successfully in Silver Hudi!")
print("Rows written:", processed.count())

spark.stop()
