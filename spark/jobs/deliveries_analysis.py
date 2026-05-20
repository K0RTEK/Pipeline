from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, corr, when, round, count
from pyspark.sql.types import DoubleType

spark = SparkSession.builder.appName("DeliveriesAnalysis").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

def read_table(db, table):
    return spark.read.format("jdbc") \
        .option("url", f"jdbc:postgresql://postgres:5432/{db}") \
        .option("dbtable", table) \
        .option("user", "admin") \
        .option("password", "admin") \
        .option("driver", "org.postgresql.Driver") \
        .load()

def write_table(df, table):
    df.write.jdbc(url="jdbc:postgresql://postgres:5432/marts", table=table, mode="overwrite",
                  properties={"user": "admin", "password": "admin", "driver": "org.postgresql.Driver"})

deliveries = read_table("raw", "deliveries")
drivers = read_table("raw", "drivers")
vehicles = read_table("raw", "vehicles")

deliveries = deliveries.join(drivers.select("driver_id", "name", "experience_years"), on="driver_id", how="left")
deliveries = deliveries.join(vehicles.select("vehicle_id", "fuel_type"), on="vehicle_id", how="left")

deliveries = deliveries.withColumn("cost_per_km", round(col("cost_usd") / col("distance_km"), 2))
deliveries = deliveries.withColumn("delay_hours", col("delay_hours").cast(DoubleType()))

delay_by_weather = deliveries.groupBy("weather_conditions").agg(
    avg("delay_hours").alias("avg_delay_hours"),
    count("*").alias("num_deliveries")
).orderBy("avg_delay_hours", ascending=False)
write_table(delay_by_weather, "delay_by_weather")

delay_by_driver = deliveries.groupBy("driver_id", "name", "experience_years").agg(
    avg("delay_hours").alias("avg_delay_hours"),
    count("*").alias("num_deliveries")
).orderBy("avg_delay_hours", ascending=False).limit(10)
write_table(delay_by_driver, "delay_by_driver")

deliveries = deliveries.withColumn(
    "distance_range",
    when(col("distance_km") < 200, "<200")
    .when((col("distance_km") >= 200) & (col("distance_km") < 400), "200-400")
    .when((col("distance_km") >= 400) & (col("distance_km") < 600), "400-600")
    .otherwise(">=600")
)
delay_by_distance = deliveries.groupBy("distance_range").agg(
    avg("delay_hours").alias("avg_delay_hours"),
    count("*").alias("num_deliveries")
).orderBy("distance_range")
write_table(delay_by_distance, "delay_by_distance")

corr_delay_distance = deliveries.select(corr("delay_hours", "distance_km")).collect()[0][0]
print(f"Correlation delay vs distance: {corr_delay_distance}")

cost_by_route = deliveries.groupBy("source", "destination").agg(
    avg("cost_per_km").alias("avg_cost_per_km"),
    count("*").alias("num_deliveries")
).orderBy("avg_cost_per_km", ascending=False)
write_table(cost_by_route, "cost_by_route")

cost_by_weather = deliveries.groupBy("weather_conditions").agg(
    avg("cost_per_km").alias("avg_cost_per_km"),
    count("*").alias("num_deliveries")
).orderBy("avg_cost_per_km", ascending=False)
write_table(cost_by_weather, "cost_by_weather")

route_efficiency = deliveries.groupBy("source", "destination").agg(
    avg("cost_per_km").alias("avg_cost_per_km"),
    avg("delay_hours").alias("avg_delay_hours"),
    count("*").alias("num_deliveries")
).filter(col("num_deliveries") > 5)  # чтобы исключить редкие маршруты
write_table(route_efficiency, "route_efficiency")

print("All analysis tables saved to marts schema.")