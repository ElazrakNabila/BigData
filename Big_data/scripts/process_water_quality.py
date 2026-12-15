
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when, lit
from pyspark.sql.types import *

spark = SparkSession.builder.appName("WaterQualityProcessing").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1. Define Kafka message schema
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

# 2. Read data from Kafka
raw = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9094")
    .option("subscribe", "qualite_eau")
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

# 3. Parse JSON messages
processed = (
    raw.select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
)

# 4. Detect anomalies
processed = processed.withColumn(
    "status",
    when(col("anomaly") == True, "ANOMALY").otherwise("NORMAL")
)

# 5. Apply water quality thresholds
processed = processed.withColumn(
    "ph_alert",
    when(col("ph").isNull(), "UNKNOWN")
    .when((col("ph") < 6.5) | (col("ph") > 8.5), "ALERT")
    .otherwise("NORMAL")
)

processed = processed.withColumn(
    "turbidity_alert",
    when(col("Turbidity").isNull(), "UNKNOWN")
    .when(col("Turbidity") > 5, "ALERT")
    .otherwise("NORMAL")
)

processed = processed.withColumn(
    "sulfate_alert",
    when(col("Sulfate").isNull(), "UNKNOWN")
    .when(col("Sulfate") > 250, "ALERT")
    .otherwise("NORMAL")
)

# 6. Generate global alert
processed = processed.withColumn(
    "global_alert",
    when(
        (col("ph_alert") == "ALERT") |
        (col("turbidity_alert") == "ALERT") |
        (col("sulfate_alert") == "ALERT") |
        (col("anomaly") == True),
        "ALERT"
    ).otherwise("NO_ALERT")
)

# 7. Display processed data
print("===== WATER QUALITY PROCESSED DATA =====")
processed.show(20, truncate=False)

print("===== THRESHOLD ALERTS =====")
processed.groupBy("global_alert").count().show()

print("===== PH ALERTS =====")
processed.groupBy("ph_alert").count().show()

print("===== TURBIDITY ALERTS =====")
processed.groupBy("turbidity_alert").count().show()

print("===== SULFATE ALERTS =====")
processed.groupBy("sulfate_alert").count().show()

print("===== INVALID PH READINGS =====")
processed.filter(
    (col("ph") < 0) | (col("ph") > 14)
).show()

spark.stop()
