from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Test-Spark-Kafka").getOrCreate()

df = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9094")
    .option("subscribe", "qualite_eau")
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

print("TOTAL KAFKA MESSAGES:", df.count())

df.selectExpr(
    "CAST(key AS STRING) AS message_key",
    "CAST(value AS STRING) AS message_value",
    "topic",
    "partition",
    "offset"
).show(10, truncate=False)

spark.stop()
