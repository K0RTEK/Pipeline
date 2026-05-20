from pyspark.sql import SparkSession
from pyspark.sql.functions import col, rand
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml import Pipeline
import pandas as pd

spark = SparkSession.builder.appName("ML_Training").config("spark.sql.adaptive.enabled", "true").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

def read_table(db, table):
    return spark.read.format("jdbc") \
        .option("url", f"jdbc:postgresql://postgres:5432/{db}") \
        .option("dbtable", table) \
        .option("user", "admin") \
        .option("password", "admin") \
        .option("driver", "org.postgresql.Driver") \
        .load()

targets = read_table("raw", "well_targets").select("well_id", "date", "daily_oil_ton")
prod = read_table("marts", "production_daily").select(
    "well_id", "date",
    "avg_pressure_prod", "avg_temperature_prod", "daily_energy_kwh", "avg_downtime_hours"
)

prod = prod.withColumn("operating_hours", 24 - col("avg_downtime_hours"))

df = targets.join(prod, on=["well_id", "date"], how="inner").filter(col("daily_oil_ton").isNotNull())

print(f"Total rows after join: {df.count()}")
df.select("date").distinct().orderBy("date").show(20)

df = df.withColumn("rand", rand(seed=42))
train_df = df.filter(col("rand") < 0.8).drop("rand")
test_df = df.filter(col("rand") >= 0.8).drop("rand")

print(f"Train rows: {train_df.count()}, Test rows: {test_df.count()}")

feature_cols = ["avg_pressure_prod", "avg_temperature_prod", "daily_energy_kwh", "operating_hours"]
target_col = "daily_oil_ton"

assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
scaler = StandardScaler(inputCol="features", outputCol="scaledFeatures", withStd=True, withMean=True)
rf = RandomForestRegressor(labelCol=target_col, featuresCol="scaledFeatures", numTrees=50, maxDepth=10, seed=42)

pipeline = Pipeline(stages=[assembler, scaler, rf])

model = pipeline.fit(train_df)

train_pred = model.transform(train_df)
test_pred = model.transform(test_df)

evaluator_rmse = RegressionEvaluator(labelCol=target_col, predictionCol="prediction", metricName="rmse")
evaluator_mae = RegressionEvaluator(labelCol=target_col, predictionCol="prediction", metricName="mae")

train_rmse = evaluator_rmse.evaluate(train_pred)
train_mae = evaluator_mae.evaluate(train_pred)
test_rmse = evaluator_rmse.evaluate(test_pred)
test_mae = evaluator_mae.evaluate(test_pred)

print(f"Train RMSE: {train_rmse}, Train MAE: {train_mae}")
print(f"Test RMSE: {test_rmse}, Test MAE: {test_mae}")

predictions = test_pred.select("date", "well_id", col(target_col).alias("actual"), col("prediction").alias("predicted"))
predictions = predictions.withColumn("error", col("actual") - col("predicted"))

def write_table(df, table):
    df.write.jdbc(url="jdbc:postgresql://postgres:5432/marts", table=table, mode="overwrite",
                  properties={"user": "admin", "password": "admin", "driver": "org.postgresql.Driver"})

write_table(predictions, "predictions")

metrics_data = [
    {"metric": "train_rmse", "value": float(train_rmse)},
    {"metric": "train_mae", "value": float(train_mae)},
    {"metric": "test_rmse", "value": float(test_rmse)},
    {"metric": "test_mae", "value": float(test_mae)}
]
metrics_df = spark.createDataFrame(pd.DataFrame(metrics_data))
write_table(metrics_df, "model_metrics")

print("Done. Predictions and metrics saved to marts.")