from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, stddev, when, to_timestamp, udf, floor, unix_timestamp, abs as spark_abs, \
    rand, max
from pyspark.sql.types import DoubleType

spark = SparkSession.builder.appName("AnomalyFailure").config("spark.sql.adaptive.enabled", "true").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

def write_table(df, table):
    df.write.jdbc(url="jdbc:postgresql://postgres:5432/marts", table=table, mode="overwrite",
                  properties={"user": "admin", "password": "admin", "driver": "org.postgresql.Driver"})

def read_table(db, table):
    return spark.read.format("jdbc") \
        .option("url", f"jdbc:postgresql://postgres:5432/{db}") \
        .option("dbtable", table) \
        .option("user", "admin") \
        .option("password", "admin") \
        .option("driver", "org.postgresql.Driver") \
        .load()

sensors = read_table("raw", "pump_sensors")
failures = read_table("raw", "pump_failures")

print(f"Sensors: {sensors.count()}, Failures: {failures.count()}")

sensors = sensors.withColumn("timestamp", to_timestamp(col("timestamp")))
failures = failures.withColumn("failure_date", to_timestamp(col("failure_date")))

stats = sensors.groupBy("pump_id").agg(
    avg("vibration").alias("vibration_mean"),
    stddev("vibration").alias("vibration_std"),
    avg("temperature").alias("temperature_mean"),
    stddev("temperature").alias("temperature_std"),
    avg("current").alias("current_mean"),
    stddev("current").alias("current_std"),
    avg("rpm").alias("rpm_mean"),
    stddev("rpm").alias("rpm_std")
)

sensors_with_stats = sensors.join(stats, on="pump_id", how="left")
for metric, mean_col, std_col in [
    ("vibration", "vibration_mean", "vibration_std"),
    ("temperature", "temperature_mean", "temperature_std"),
    ("current", "current_mean", "current_std"),
    ("rpm", "rpm_mean", "rpm_std")
]:
    sensors_with_stats = sensors_with_stats.withColumn(
        f"{metric}_zscore",
        when(col(std_col) > 0, (col(metric) - col(mean_col)) / col(std_col)).otherwise(0)
    )
    sensors_with_stats = sensors_with_stats.withColumn(
        f"{metric}_anomaly",
        when(spark_abs(col(f"{metric}_zscore")) > 3, 1).otherwise(0)
    )

sensors_with_stats = sensors_with_stats.withColumn(
    "is_anomaly",
    when((col("vibration_anomaly") + col("temperature_anomaly") + col("current_anomaly") + col("rpm_anomaly")) > 0, 1).otherwise(0)
)

anomalies = sensors_with_stats.filter(col("is_anomaly") == 1).select("pump_id", "timestamp", "vibration", "temperature", "current", "rpm", "vibration_zscore", "temperature_zscore", "current_zscore", "rpm_zscore")
if anomalies.count() > 0:
    write_table(anomalies, "anomalies")
    print(f"Saved {anomalies.count()} anomalies")
else:
    print("No anomalies found")

failures = failures.withColumnRenamed("failure_date", "failure_timestamp")
sensors_with_failure = sensors.join(failures, on="pump_id", how="left")
sensors_with_failure = sensors_with_failure.withColumn(
    "hours_to_failure",
    when(col("failure_timestamp").isNotNull(),
         (col("failure_timestamp").cast("long") - col("timestamp").cast("long")) / 3600)
    .otherwise(None)
)
sensors_with_failure = sensors_with_failure.withColumn(
    "failure_label",
    when((col("hours_to_failure") > 0) & (col("hours_to_failure") <= 24), 1).otherwise(0)
)

sensors_with_failure = sensors_with_failure.withColumn(
    "time_bucket",
    floor(unix_timestamp(col("timestamp")) / (6*3600))
)
agg_features = sensors_with_failure.groupBy("pump_id", "time_bucket").agg(
    avg("vibration").alias("avg_vibration"),
    avg("temperature").alias("avg_temperature"),
    avg("current").alias("avg_current"),
    avg("rpm").alias("avg_rpm"),
    max("vibration").alias("max_vibration"),
    stddev("vibration").alias("std_vibration"),
    max("failure_label").alias("target")
).filter(col("target").isNotNull())

if agg_features.count() == 0:
    raise ValueError("No labeled data for training. Check failure labels.")

agg_features = agg_features.withColumn("rand", rand(seed=42))
train_df = agg_features.filter(col("rand") < 0.8).drop("rand")
test_df = agg_features.filter(col("rand") >= 0.8).drop("rand")
print(f"Train rows: {train_df.count()}, Test rows: {test_df.count()}")

feature_cols = ["avg_vibration", "avg_temperature", "avg_current", "avg_rpm", "max_vibration", "std_vibration"]
assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
scaler = StandardScaler(inputCol="features", outputCol="scaledFeatures", withStd=True, withMean=True)
rf = RandomForestClassifier(labelCol="target", featuresCol="scaledFeatures", numTrees=50, maxDepth=5, seed=42)

pipeline = Pipeline(stages=[assembler, scaler, rf])
model = pipeline.fit(train_df)

train_pred = model.transform(train_df)
test_pred = model.transform(test_df)
evaluator = BinaryClassificationEvaluator(labelCol="target", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
train_auc = evaluator.evaluate(train_pred)
test_auc = evaluator.evaluate(test_pred)
print(f"Train AUC: {train_auc}, Test AUC: {test_auc}")

risk_scores = test_pred.select("pump_id", "time_bucket", "target", "probability")
extract_prob = udf(lambda v: float(v[1]) if v is not None and len(v) > 1 else 0.0, DoubleType())
risk_scores = risk_scores.withColumn("risk_score", extract_prob(col("probability")))
risk_scores = risk_scores.drop("probability")
write_table(risk_scores, "pump_risk_scores")
print("Saved pump_risk_scores")

from pyspark.sql.functions import date_sub
sensors_with_failure_filtered = sensors_with_failure.filter(col("failure_timestamp").isNotNull()) \
    .filter(col("timestamp") >= date_sub(col("failure_timestamp"), 5)) \
    .filter(col("timestamp") <= col("failure_timestamp"))
if sensors_with_failure_filtered.count() > 0:
    sensors_with_failure_filtered = sensors_with_failure_filtered.withColumn(
        "hours_before_failure",
        (col("failure_timestamp").cast("long") - col("timestamp").cast("long")) / 3600
    )
    vibration_before_failure = sensors_with_failure_filtered.select("pump_id", "hours_before_failure", "vibration")
    write_table(vibration_before_failure, "vibration_before_failure")
    print("Saved vibration_before_failure")
else:
    print("No data for vibration before failure")

print("Done. All results saved to marts schema.")