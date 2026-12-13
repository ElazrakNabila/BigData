from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("HudiS3ATest")
    .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .getOrCreate()
)

print("SPARK:", spark.version)
print("HUDI:", spark._jvm.java.lang.Class.forName("org.apache.spark.sql.hudi.HoodieSparkSessionExtension"))
print("S3A:", spark._jvm.java.lang.Class.forName("org.apache.hadoop.fs.s3a.S3AFileSystem"))

spark.stop()
