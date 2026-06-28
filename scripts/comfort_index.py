from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, abs, col

BUCKET = "weather-comparison-project-brumak"

spark = (
    SparkSession.builder
    .appName("ComfortIndex")
    .getOrCreate()
)

# Read raw weather data
df = (
    spark.read
    .option("header", True)
    .csv(f"s3://{BUCKET}/raw/")
)

# Convert columns to numeric
numeric_columns = [
    "temperature",
    "humidity"
]

for col_name in numeric_columns:
    df = df.withColumn(
        col_name,
        col(col_name).cast("double")
    )

# Calculate average station conditions
station_avg = (
    df.groupBy("station_id")
      .agg(
          avg("temperature").alias("avg_temperature"),
          avg("humidity").alias("avg_humidity")
      )
)

# Comfort Index
#
# Ideal conditions:
# Temperature = 22°C
# Humidity = 50%
#
# Formula:
# 100
# - 2 * |temperature - 22|
# - 0.5 * |humidity - 50|

comfort_index = (
    station_avg
    .withColumn(
        "comfort_index",
        100
        - 2 * abs(col("avg_temperature") - 22)
        - 0.5 * abs(col("avg_humidity") - 50)
    )
)

# Optional: round values
comfort_index = comfort_index.select(
    "station_id",
    "avg_temperature",
    "avg_humidity",
    col("comfort_index").alias("comfort_index")
)

comfort_index.show(truncate=False)

# Save results
(
    comfort_index.write
    .mode("overwrite")
    .option("header", True)
    .csv(
        f"s3://{BUCKET}/processed/comfort-index/"
    )
)

print("Comfort index calculation completed.")

spark.stop()