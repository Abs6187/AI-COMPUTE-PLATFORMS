"""
Assignment for Day 10.
Student Performance Prediction with Spark's MLlib.
"""

import os
import sys
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler, StringIndexer, OneHotEncoder, Imputer, StandardScaler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import MulticlassClassificationEvaluator, BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array

spark = (
    SparkSession
    .builder
    .appName("Assignment-Student Performance Prediction")
    .getOrCreate()
)
spark.sparkContext.setLogLevel('WARN')

# Explicit schemas from Day_10_Assignment.pdf
test_schema = StructType([
    StructField("student_id", StringType(), True),
    StructField("attendance_pct", DoubleType(), True),
    StructField("study_hours_per_week", DoubleType(), True),
    StructField("assignments_completed", IntegerType(), True),
    StructField("previous_score", DoubleType(), True),
    StructField("extracurricular", IntegerType(), True),
    StructField("study_mode", StringType(), True),
    StructField("parental_support", StringType(), True),
])

train_schema = StructType(
    test_schema.fields + [StructField("passed", IntegerType(), True)]
)

# LOADING THE DATASET
data_path = os.path.join(os.path.dirname(__file__), '..', 'data', 'training_data.csv')
test_data_path = os.path.join(os.path.dirname(__file__), '..', 'data', 'test_data.csv')

df = spark.read.csv(data_path, header=True, schema=train_schema)
test_df = spark.read.csv(test_data_path, header=True, schema=test_schema)
print(f"Total rows = {df.count()}")
df.printSchema()
print(f"Data rows:  {df.count()}, testing rows:  {test_df.count()}")

train_df, validation_df = df.randomSplit([0.8, 0.2], 42)
print(f"Training rows: {train_df.count()}, validation rows: {validation_df.count()}")

# Building Pipeline Stages
imputer = Imputer(
    inputCols=["previous_score"],
    outputCols=["previous_score_imputed"],
    strategy="median"
)

indexer = StringIndexer(
    inputCols=[
        "study_mode",
        "parental_support"
    ],
    outputCols=[
        "study_mode_idx",
        "parental_support_idx"
    ],
    handleInvalid="keep"
)

encoder = OneHotEncoder(
    inputCols=[
        "study_mode_idx",
        "parental_support_idx"
    ],
    outputCols=[
        "study_mode_vec",
        "parental_support_vec"
    ],
    handleInvalid="keep"
)

assembler = VectorAssembler(
    inputCols=[
        "attendance_pct",
        "study_hours_per_week",
        "assignments_completed",
        "previous_score_imputed",
        "extracurricular",
        "study_mode_vec",
        "parental_support_vec"
    ],
    outputCol="raw_features"
)

scaler = StandardScaler(
    inputCol="raw_features",
    outputCol="features",
    withStd=True,
    withMean=False
)

# PIPELINE
lr_a = LogisticRegression(
    featuresCol="features",
    labelCol="passed",
    regParam=0.01,
    maxIter=100
)
lr_b = LogisticRegression(
    featuresCol="features",
    labelCol="passed",
    regParam=1.0,
    maxIter=100
)

# BUILDING THE PIPELINE AND FITTING THE MODEL
pl_a = Pipeline(
    stages=[
        imputer,
        indexer,
        encoder,
        assembler,
        scaler,
        lr_a
    ]
)
pl_b = Pipeline(
    stages=[
        imputer,
        indexer,
        encoder,
        assembler,
        scaler,
        lr_b
    ]
)

model_a = pl_a.fit(train_df)
model_b = pl_b.fit(train_df)

# VALIDATION
validation_a = model_a.transform(validation_df)
validation_b = model_b.transform(validation_df)

auc_evaluator = BinaryClassificationEvaluator(labelCol="passed", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
accuracy_evaluator = MulticlassClassificationEvaluator(labelCol="passed", predictionCol="prediction", metricName="accuracy")

auc_a = auc_evaluator.evaluate(validation_a)
auc_b = auc_evaluator.evaluate(validation_b)
accuracy_a = accuracy_evaluator.evaluate(validation_a)
accuracy_b = accuracy_evaluator.evaluate(validation_b)

print(f"Validation AUC: regParam=0.01: {auc_a:.4f}, regParam=1.0: {auc_b:.4f}")
print(f"Accuracy A: {accuracy_a}")
print(f"Accuracy B: {accuracy_b}")

if auc_a >= auc_b:
    best_model = model_a
    best_validation = validation_a
else:
    best_model = model_b
    best_validation = validation_b

print(f"Selected validation accuracy: {accuracy_evaluator.evaluate(best_validation):.4f}")
print(f"Selected regParam: {0.01 if auc_a >= auc_b else 1.0}, AUC: {max(auc_a, auc_b):.4f}")

# SAVING, RELOADING AND USING THE SELECTED FITTING PUPELINE FOR UNLABALED TEST DATA.
output_path = os.path.join(os.path.dirname(__file__), "output")
model_path = os.path.join(output_path, "student_performance_model")
predictions_path = os.path.join(output_path, "test_predictions")

best_model.write().overwrite().save(model_path)
print(f"Saved PipelineModel to: {model_path}")

saved_model = PipelineModel.load(model_path)
print(f"Loaded test_data.csv: {test_df.count()} rows")

scored_df = saved_model.transform(test_df)
final_preds = (
    scored_df
    .withColumn("prob_arr", vector_to_array(F.col("probability")))
    .select(
        F.col("student_id"),
        F.col("study_mode"),
        F.col("parental_support"),
        F.col("prediction").cast("int").alias("predicted_passed"),
        F.round(F.col("prob_arr")[1], 4).alias("pass_probability"),
    )
    .orderBy("student_id")
)

print("=== Final Test Predictions (test_data.csv) ===")
final_preds.show(25, truncate=False)

final_preds.coalesce(1).write.mode("overwrite").option("header", "true").csv(predictions_path)
print(f"Saved test predictions CSV to: {predictions_path}")

spark.stop()
