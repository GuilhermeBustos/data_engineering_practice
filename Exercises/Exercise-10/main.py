from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    unix_timestamp,
    sum as _sum,
    date_format,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
)
import great_expectations as ge

# Create a SparkSession
spark = SparkSession.builder.appName("BikeRideDuration").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Define the schema based on the provided CSV structure
schema = StructType(
    [
        StructField("ride_id", StringType(), True),
        StructField("rideable_type", StringType(), True),
        StructField("started_at", StringType(), True),
        StructField("ended_at", StringType(), True),
        StructField("start_station_name", StringType(), True),
        StructField("start_station_id", StringType(), True),
        StructField("end_station_name", StringType(), True),
        StructField("end_station_id", StringType(), True),
        StructField("start_lat", DoubleType(), True),
        StructField("start_lng", DoubleType(), True),
        StructField("end_lat", DoubleType(), True),
        StructField("end_lng", DoubleType(), True),
        StructField("member_casual", StringType(), True),
    ]
)

input_csv_path = "data/202306-divvy-tripdata.csv"

df = spark.read.csv(input_csv_path, header=True, schema=schema, mode="DROPMALFORMED")

df = df.withColumn(
    "started_at", to_timestamp(col("started_at"), "yyyy-MM-dd HH:mm:ss")
).withColumn("ended_at", to_timestamp(col("ended_at"), "yyyy-MM-dd HH:mm:ss"))

df = df.withColumn(
    "duration_seconds",
    unix_timestamp(col("ended_at")) - unix_timestamp(col("started_at")),
)

df = df.withColumn("date", date_format(col("started_at"), "yyyy-MM-dd"))

ge_df = ge.dataset.SparkDFDataset(df)

inconsistent_trip_duration_result = ge_df.expect_column_values_to_be_between(
    column="duration_seconds", min_value=0, max_value=86400
)

print("Inconsistent data found:", inconsistent_trip_duration_result)

df = df.filter((col("duration_seconds") >= 0) & (col("duration_seconds") <= 86400))

daily_durations = df.groupBy("date").agg(
    _sum("duration_seconds").alias("total_duration_seconds")
)

clean_ge_df = ge.dataset.SparkDFDataset(df)

valid_trip_duration_result = clean_ge_df.expect_column_values_to_be_between(
    column="duration_seconds", min_value=0, max_value=86400
)

valid_trip_start_time = clean_ge_df.expect_column_pair_values_A_to_be_greater_than_B(
    column_A="ended_at", column_B="started_at"
)

if (
    valid_trip_duration_result["success"] == True
    and valid_trip_start_time["success"] == True
):
    output_parquet_path = "results/output_file.parquet"
    daily_durations.coalesce(1).write.mode("overwrite").parquet(output_parquet_path)
    print(
        f"Succesfully generated the parquet file: {output_parquet_path.split('/')[-1]}"
    )
else:
    print(
        "Inconsistent data found in trips duration and/or trips start time results.",
        "\n" * 2,
    )
    print(
        "Trips duration validation results:",
        valid_trip_duration_result,
        "\n" * 3,
        "Trips start time validation results:",
        valid_trip_start_time,
    )
