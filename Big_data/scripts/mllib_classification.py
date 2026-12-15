
from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

# 1. Create Spark session
spark = (
    SparkSession.builder
    .appName("WaterQuality-MLlib-Classification")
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
df.printSchema()

# 3. Prepare features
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
    outputCol="features"
)

data = assembler.transform(df).select(
    "features",
    df["Potability"].cast("double").alias("label")
)

# 4. Split dataset: 80% training, 20% testing
train_data, test_data = data.randomSplit(
    [0.8, 0.2],
    seed=42
)

print("Training rows:", train_data.count())
print("Testing rows:", test_data.count())

# 5. Create Random Forest model
rf = RandomForestClassifier(
    labelCol="label",
    featuresCol="features",
    numTrees=50,
    maxDepth=5,
    seed=42
)

# 6. Train model
model = rf.fit(train_data)

print("===== MODEL TRAINING COMPLETED =====")

# 7. Make predictions
predictions = model.transform(test_data)

print("===== PREDICTIONS =====")
predictions.select(
    "label",
    "prediction",
    "probability"
).show(20, truncate=False)

# 8. Evaluate model
evaluator = MulticlassClassificationEvaluator(
    labelCol="label",
    predictionCol="prediction",
    metricName="accuracy"
)

accuracy = evaluator.evaluate(predictions)

print("===== MODEL EVALUATION =====")
print("Accuracy:", round(accuracy * 100, 2), "%")

# 9. Save trained model
model.write().overwrite().save(
    "/workspace/models/water_quality_random_forest"
)

print("Model saved successfully!")

spark.stop()
