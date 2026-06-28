from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, sum

BUCKET = "weather-comparison-project-brumak"

spark = (
    SparkSession.builder
    .appName("WeatherStationComparison")
    .getOrCreate()
)

# Read all station CSVs
df = (
    spark.read
    .option("header", True)
    .csv(f"s3://{BUCKET}/raw/")
)

# Convert numeric columns
numeric_columns = [
    "temperature",
    "humidity",
    "pressure",
    "wind_speed",
    "rain_mm"
]

for col_name in numeric_columns:
    df = df.withColumn(
        col_name,
        df[col_name].cast("double")
    )


# Average Temperature
avg_temp = (
    df.groupBy("station_id")
      .agg(avg("temperature").alias("avg_temperature"))
)

avg_temp.write.mode("overwrite").option(
    "header", True
).csv(
    f"s3://{BUCKET}/processed/average-temperature/"
)


# Humidity
humidity = (
    df.groupBy("station_id")
      .agg(avg("humidity").alias("avg_humidity"))
)

humidity.write.mode("overwrite").option(
    "header", True
).csv(
    f"s3://{BUCKET}/processed/humidity/"
)


# Pressure
pressure = (
    df.groupBy("station_id")
      .agg(avg("pressure").alias("avg_pressure"))
)

pressure.write.mode("overwrite").option(
    "header", True
).csv(
    f"s3://{BUCKET}/processed/pressure/"
)

# -------------------------
# Wind Speed
# -------------------------

wind = (
    df.groupBy("station_id")
      .agg(avg("wind_speed").alias("avg_wind_speed"))
)

wind.write.mode("overwrite").option(
    "header", True
).csv(
    f"s3://{BUCKET}/processed/wind-speed/"
)


# Rainfall
rainfall = (
    df.groupBy("station_id")
      .agg(sum("rain_mm").alias("total_rainfall"))
)

rainfall.write.mode("overwrite").option(
    "header", True
).csv(
    f"s3://{BUCKET}/processed/rainfall/"
)

print("All station comparison datasets written successfully.")

spark.stop()