from pyspark.sql.functions import col, when, avg, stddev, to_date, sum as spark_sum, count, lit
from pyspark.sql import SparkSession, DataFrame
from spark.common.spark_common import read_table, get_spark_session, write_table_to_s3, get_tables_list, write_table


def clean_numeric_columns(df: DataFrame, numeric_cols: list, outlier_std: float = 3.0) -> DataFrame:
    for c in numeric_cols:
        df = df.withColumn(c, when(col(c).isNull(), 0).otherwise(col(c)))

    # Фильтрация выбросов
    if outlier_std is not None:
        for c in numeric_cols:
            stats = df.select(avg(c).alias("mean"), stddev(c).alias("std")).collect()[0]
            mean_val = float(stats["mean"]) if stats["mean"] is not None else 0.0
            std_val = float(stats["std"]) if stats["std"] is not None else 0.0
            if std_val > 0:
                lower = mean_val - outlier_std * std_val
                upper = mean_val + outlier_std * std_val
                df = df.filter((col(c) >= lower) & (col(c) <= upper))
    return df


def build_production_features(df: DataFrame) -> DataFrame:
    df = df.withColumn("date", to_date(col("date")))
    numeric_cols = ["oil_ton", "gas_m3", "water_m3", "energy_kwh", "downtime_hours", "temperature", "pressure"]
    df_clean = clean_numeric_columns(df, numeric_cols)
    features = df_clean.groupBy("well_id", "date").agg(
        avg("oil_ton").alias("daily_oil_ton"),
        avg("gas_m3").alias("daily_gas_m3"),
        avg("water_m3").alias("daily_water_m3"),
        avg("energy_kwh").alias("daily_energy_kwh"),
        avg("downtime_hours").alias("avg_downtime_hours"),
        avg("temperature").alias("avg_temperature_prod"),
        avg("pressure").alias("avg_pressure_prod"),
        (avg("downtime_hours") / 24).alias("downtime_ratio")
    )
    return features


def build_telemetry_features(df: DataFrame) -> DataFrame:
    df = df.withColumn("date", to_date(col("timestamp")))
    numeric_cols = ["pump_speed_rpm", "pump_current", "pressure_in", "pressure_out", "temperature", "vibration", "oil_flow_rate"]
    df_clean = clean_numeric_columns(df, numeric_cols)
    features = df_clean.groupBy("well_id", "date").agg(
        avg("pump_speed_rpm").alias("avg_pump_speed_rpm"),
        avg("pump_current").alias("avg_pump_current"),
        avg("pressure_in").alias("avg_pressure_in"),
        avg("pressure_out").alias("avg_pressure_out"),
        avg("temperature").alias("avg_temperature_telemetry"),
        avg("vibration").alias("avg_vibration"),
        avg("oil_flow_rate").alias("avg_oil_flow_rate")
    )
    return features


def build_pump_features(df: DataFrame, spark: SparkSession) -> DataFrame:
    df = df.withColumn("date", to_date(col("timestamp")))
    numeric_cols = ["temperature", "vibration", "current", "rpm", "pressure"]
    df_clean = clean_numeric_columns(df, numeric_cols)

    features = df_clean.groupBy("pump_id", "date").agg(
        avg("temperature").alias("avg_pump_temp"),
        avg("vibration").alias("avg_pump_vibration"),
        avg("current").alias("avg_pump_current"),
        avg("rpm").alias("avg_pump_rpm"),
        avg("pressure").alias("avg_pump_pressure")
    )

    pumps_df = read_table(spark, database='raw', table_name='pumps')
    if pumps_df and pumps_df.count() > 0:
        features = features.join(
            pumps_df.select("pump_id", "well_id"),
            on="pump_id",
            how="left"
        )
    return features


def build_logistics_features(df: DataFrame) -> DataFrame:
    df = df.withColumn("date", to_date(col("date")))
    numeric_cols = ["volume_ton", "cost_usd", "delay_hours", "distance_km"]
    df_clean = clean_numeric_columns(df, numeric_cols)
    features = df_clean.groupBy("date", "source", "destination", "product_type").agg(
        spark_sum("volume_ton").alias("total_volume_ton"),
        avg("cost_usd").alias("avg_cost_per_delivery"),
        avg("delay_hours").alias("avg_delay_hours"),
        spark_sum("distance_km").alias("total_distance_km"),
        count("*").alias("num_deliveries")
    )
    return features


def clean_string_nulls(df: DataFrame) -> DataFrame:
    for c in df.columns:
        if df.schema[c].dataType.typeName() == "string":
            df = df.withColumn(c, when(col(c).isNull(), lit("")).otherwise(col(c)))
    return df


def main():
    spark = get_spark_session('ML', use_s3=True)
    tables = get_tables_list()

    processing_map = {
        "production": (build_production_features, "features/production_daily", False),
        "well_telemetry": (build_telemetry_features, "features/well_telemetry_daily", False),
        "pump_sensors": (build_pump_features, "features/pump_sensors_daily", True),
        "deliveries": (build_logistics_features, "features/deliveries_daily", False),
    }

    for table in tables:
        print(f"Processing table: {table}")
        df = read_table(spark, database='raw', table_name=table)

        if table in processing_map:
            transform_func, output_path, needs_spark = processing_map[table]
            if needs_spark:
                df_result = transform_func(df, spark)
            else:
                df_result = transform_func(df)
        else:
            output_path = f"raw_copy/{table}"
            df_result = clean_string_nulls(df)

        partition_cols = ['date'] if 'date' in df_result.columns else None
        write_table_to_s3(
            df_result,
            bucket="spark-data",
            path=output_path,
            file_format="parquet",
            mode="overwrite",
            partition_cols=partition_cols
        )

        if table in ["production", "well_telemetry", "deliveries"]:
            pg_table_name = f"{table}_daily"
            write_table(df_result, database="marts", table_name=pg_table_name, mode="overwrite")
            print(f"Written to PostgreSQL marts.{pg_table_name}")

if __name__ == "__main__":
    main()