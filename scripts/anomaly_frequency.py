from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    avg,
    stddev,
    when,
    sum as spark_sum
)

BUCKET = "weather-comparison-project-brumak"

spark = (
    SparkSession.builder
    .appName("AnomalyFrequency")
    .getOrCreate()
)

# Read raw weather data
df = (
    spark.read
    .option("header", True)
    .csv(f"s3://{BUCKET}/raw/")
)

# Convert numeric columns
numeric_columns = [
    "temperature",
    "pressure",
    "rain_mm"
]

for column_name in numeric_columns:
    df = df.withColumn(
        column_name,
        col(column_name).cast("double")
    )

# Calculate global statistics
stats = (
    df.agg(
        avg("temperature").alias("temp_mean"),
        stddev("temperature").alias("temp_std"),

        avg("pressure").alias("pressure_mean"),
        stddev("pressure").alias("pressure_std"),

        avg("rain_mm").alias("rain_mean"),
        stddev("rain_mm").alias("rain_std")
    )
    .collect()[0]
)

temp_mean = stats["temp_mean"]
temp_std = stats["temp_std"]

pressure_mean = stats["pressure_mean"]
pressure_std = stats["pressure_std"]

rain_mean = stats["rain_mean"]
rain_std = stats["rain_std"]


# Mark anomalies
anomalies = (
    df
    .withColumn(
        "temp_anomaly",
        when(
            (col("temperature") > temp_mean + 2 * temp_std) |
            (col("temperature") < temp_mean - 2 * temp_std),
            1
        ).otherwise(0)
    )
    .withColumn(
        "pressure_anomaly",
        when(
            (col("pressure") > pressure_mean + 2 * pressure_std) |
            (col("pressure") < pressure_mean - 2 * pressure_std),
            1
        ).otherwise(0)
    )
    .withColumn(
        "rain_anomaly",
        when(
            (col("rain_mm") > rain_mean + 2 * rain_std) |
            (col("rain_mm") < rain_mean - 2 * rain_std),
            1
        ).otherwise(0)
    )
)


# Count anomalies per station
anomaly_frequency = (
    anomalies
    .groupBy("station_id")
    .agg(
        spark_sum("temp_anomaly").alias("temperature_anomalies"),
        spark_sum("pressure_anomaly").alias("pressure_anomalies"),
        spark_sum("rain_anomaly").alias("rainfall_anomalies")
    )
)

anomaly_frequency = (
    anomaly_frequency
    .withColumn(
        "total_anomalies",
        col("temperature_anomalies")
        + col("pressure_anomalies")
        + col("rainfall_anomalies")
    )
)

anomaly_frequency.show(truncate=False)


# Save results
(
    anomaly_frequency.write
    .mode("overwrite")
    .option("header", True)
    .csv(
        f"s3://{BUCKET}/processed/anomaly-frequency/"
    )
)

print("Anomaly frequency calculation completed.")

spark.stop()