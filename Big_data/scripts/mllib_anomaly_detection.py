
from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml import Pipeline
from pyspark.sql.functions import col, udf
from pyspark.sql.types import DoubleType

# 1. Create Spark session
spark = (
    SparkSession.builder
    .appName("WaterQuality-MLlib-Anomaly-Detection")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Load cleaned dataset
df = spark.read.csv(
    "/workspace/data/water_potability_clean.csv",
    header=True,
    inferSchema=True
)

print("===== DATASET INFORMATION =====")
print("Total rows:", df.count())

# 3. Select water quality features
feature_columns = [
    "ph",
    "Hardness",
    "Solids",
    "Chloramines",
    "Sulfate",
    "Conductivity",
    "Organic_carbon",
    "Trihalomethanes",
    "Turbidity"
]

assembler = VectorAssembler(
    inputCols=feature_columns,
    outputCol="raw_features"
)

# 4. Normalize features
scaler = StandardScaler(
    inputCol="raw_features",
    outputCol="features",
    withStd=True,
    withMean=True
)

# 5. Apply KMeans clustering
kmeans = KMeans(
    k=2,
    seed=42,
    featuresCol="features",
    predictionCol="cluster"
)

pipeline = Pipeline(stages=[
    assembler,
    scaler,
    kmeans
])

model = pipeline.fit(df)

# 6. Calculate distance from assigned cluster center
predictions = model.transform(df)

kmeans_model = model.stages[-1]
centers = kmeans_model.clusterCenters()

def calculate_distance(features, cluster):
    center = centers[int(cluster)]
    return float(features.squared_distance(center) ** 0.5)

distance_udf = udf(calculate_distance, DoubleType())

predictions = predictions.withColumn(
    "distance",
    distance_udf(col("features"), col("cluster"))
)

# 7. Define anomaly threshold (95th percentile)
threshold = predictions.approxQuantile(
    "distance",
    [0.95],
    0.01
)[0]

predictions = predictions.withColumn(
    "anomaly",
    col("distance") > threshold
)

# 8. Display results
print("===== ANOMALY DETECTION RESULTS =====")
print("Distance threshold:", round(threshold, 4))

predictions.groupBy("anomaly").count().show()

print("===== DETECTED ANOMALIES =====")
predictions.filter(
    col("anomaly") == True
).select(
    *feature_columns,
    "Potability",
    "cluster",
    "distance",
    "anomaly"
).show(20, truncate=False)

# 9. Save results
output_path = "/workspace/data/anomaly_results"

predictions.select(
    *feature_columns,
    "Potability",
    "cluster",
    "distance",
    "anomaly"
).write.mode("overwrite").option(
    "header", True
).csv(output_path)

# 10. Save trained pipeline model
model.write().overwrite().save(
    "/workspace/models/water_quality_kmeans"
)

print("===== ANOMALY DETECTION COMPLETED =====")
print("Results saved:", output_path)
print("KMeans model saved successfully!")

spark.stop()
