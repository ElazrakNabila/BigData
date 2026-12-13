from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("HudiCheck") \
    .config("spark.jars", "/tmp/hudi.jar") \
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension") \
    .getOrCreate()

print("SPARK VERSION:", spark.version)
print("HUDI EXTENSION:", spark._jvm.java.lang.Class.forName(
    "org.apache.spark.sql.hudi.HoodieSparkSessionExtension"
))

spark.stop()
