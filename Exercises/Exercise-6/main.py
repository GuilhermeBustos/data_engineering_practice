from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_replace, col
import zipfile
import os


def read_zip_csv(spark, zip_path):
    with zipfile.ZipFile(zip_path) as z:
        csv_name = z.namelist()[0]
        with z.open(csv_name) as f:
            content = f.read().decode("utf-8")
        rdd = spark.sparkContext.parallelize(content.splitlines())
        return spark.read.csv(rdd, header=True, inferSchema=True)


def main():
    spark = SparkSession.builder.appName("Exercise6").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    first_df = read_zip_csv(spark, "data/Divvy_Trips_2019_Q4.zip")
    first_df = first_df.withColumn(
        "tripduration", regexp_replace(col("tripduration"), ",", "").cast("double")
    )
    first_df.createOrReplaceTempView("trips")

    avg_trip = spark.sql(
        """
        SELECT 
          DATE(start_time) AS day,
          AVG(tripduration) AS trip_duration
        FROM trips
        GROUP BY
          DATE(start_time)
        ORDER BY
          day;
      """
    )

    trips_per_day = spark.sql(
        """
        SELECT 
          DATE(start_time) AS day,
          COUNT(trip_id) AS trip_count
        FROM trips
        GROUP BY
          DATE(start_time)
        ORDER BY
          day;
      """
    )

    popular_start_station_trip = spark.sql(
        """
        SELECT
          year,
          month,
          most_popular_station,
          most_popular_station_count
        FROM
          (
            SELECT 
              YEAR(start_time) AS year,
              MONTH(start_time) AS month,
              from_station_name AS most_popular_station,
              COUNT(from_station_name) AS most_popular_station_count,
              RANK() OVER(
                PARTITION BY YEAR(start_time), MONTH(start_time)
                ORDER BY COUNT(from_station_name) DESC
              ) AS rank
              FROM trips
              GROUP BY
                YEAR(start_time),
                MONTH(start_time),
                from_station_name
          )
        WHERE rank = 1
      """
    )

    popular_three_trip_station = spark.sql(
        """
        SELECT
          day,
          most_popular_station,
          most_popular_trip_station_count
        FROM
          (
            SELECT 
              DATE(start_time) AS day,
              from_station_name AS most_popular_station,
              COUNT(from_station_name) AS most_popular_trip_station_count,
              RANK() OVER(
                PARTITION BY DATE(start_time)
                ORDER BY COUNT(from_station_name) DESC
              ) AS rank
            FROM trips
            WHERE
              DATE(start_time) >= DATE_SUB((SELECT MAX(DATE(start_time)) FROM trips), 14)
            GROUP BY
              DATE(start_time),
              from_station_name
          )
        WHERE rank <= 3
        ORDER BY
          day ASC,
          most_popular_trip_station_count DESC
      """
    )

    average_trips_per_gender = spark.sql(
        """
        SELECT 
          AVG((UNIX_TIMESTAMP(end_time) - UNIX_TIMESTAMP(start_time)) / 60) AS avg_trip_duration,
          gender
        FROM trips
        WHERE gender IS NOT NULL
        GROUP BY
          gender
        ORDER BY
          avg_trip_duration DESC;
      """
    )

    rider_age_highest_trip_duration = spark.sql(
        """
        SELECT 
          (UNIX_TIMESTAMP(end_time) - UNIX_TIMESTAMP(start_time)) / 60 AS trip_duration,
          YEAR(end_time) - birthyear AS rider_age
        FROM trips
        WHERE 
          (YEAR(end_time) - birthyear) IS NOT NULL
        ORDER BY
          trip_duration DESC
        LIMIT 10;
      """
    )

    rider_age_lowest_trip_duration = spark.sql(
        """
        SELECT 
          (UNIX_TIMESTAMP(end_time) - UNIX_TIMESTAMP(start_time)) / 60 AS trip_duration,
          YEAR(end_time) - birthyear AS rider_age
        FROM trips
        WHERE 
          (YEAR(end_time) - birthyear) IS NOT NULL
        AND
          ((UNIX_TIMESTAMP(end_time) - UNIX_TIMESTAMP(start_time)) / 60) > 0
        ORDER BY
          trip_duration ASC
        LIMIT 10;
      """
    )

    second_df = read_zip_csv(spark, "data/Divvy_Trips_2020_Q1.zip")
    second_df.createOrReplaceTempView("trips2020")

    second_df_avg_trip = spark.sql(
        """
        SELECT
          DATE(started_at) AS day,
          AVG((UNIX_TIMESTAMP(ended_at) - UNIX_TIMESTAMP(started_at)) / 60) AS trip_duration
        FROM trips2020
        GROUP BY
          DATE(started_at)
        ORDER BY
          day ASC;
      """
    )

    second_df_trips_per_day = spark.sql(
        """
        SELECT
          DATE(started_at) AS day,
          COUNT(ride_id) as ride_count
        FROM trips2020
        GROUP BY
          DATE(started_at)
        ORDER BY
          day ASC;
      """
    )

    second_df_most_popular_trip_station_per_month = spark.sql(
        """
        SELECT
          year,
          month,
          start_station_name,
          start_station_name_count
        FROM
          (
            SELECT
              YEAR(started_at) AS year,
              MONTH(started_at) AS month,
              start_station_name,
              COUNT(start_station_name) AS start_station_name_count,
              RANK() OVER(
                PARTITION BY YEAR(started_at), MONTH(started_at)
                ORDER BY COUNT(start_station_name) DESC
              ) AS rank
            FROM trips2020
            GROUP BY
              YEAR(started_at),
              MONTH(started_at),
              start_station_name
            ORDER BY
              year,
              month
          )
        WHERE rank = 1
      """
    )

    second_df_most_popular_trip_stations_per_day = spark.sql(
        """
        SELECT
          day,
          start_station_name,
          start_station_name_count
        FROM
          (
            SELECT
              DATE(started_at) as day,
              start_station_name,
              COUNT(start_station_name) as start_station_name_count,
              RANK() OVER(
                PARTITION BY DATE(started_at)
                ORDER BY COUNT(start_station_name) DESC
              ) AS rank
            FROM trips2020
            WHERE
              DATE(started_at) >= DATE_SUB((SELECT MAX(DATE(started_at)) FROM trips2020), 14)
            GROUP BY
              DATE(started_at),
              start_station_name
          )
        WHERE rank <= 3
        ORDER BY
          day ASC,
          start_station_name_count DESC;
      """
    )

    if not os.path.exists("reports"):
        os.makedirs("reports")

    reports = [
        (avg_trip, "avg_trip_duration_per_day"),
        (trips_per_day, "trips_per_day"),
        (popular_start_station_trip, "most_popular_station_per_month"),
        (popular_three_trip_station, "top_3_stations_last_two_weeks"),
        (average_trips_per_gender, "avg_trip_duration_per_gender"),
        (rider_age_highest_trip_duration, "top_10_ages_longest_trips"),
        (rider_age_lowest_trip_duration, "top_10_ages_shortest_trips"),
        (second_df_avg_trip, "avg_trip_duration_per_day_second_df"),
        (second_df_trips_per_day, "trips_per_day_second_df"),
        (
            second_df_most_popular_trip_station_per_month,
            "most_popular_station_per_month_second_df",
        ),
        (
            second_df_most_popular_trip_stations_per_day,
            "top_3_stations_last_two_weeks_second_df",
        ),
    ]

    for idx, (df, name) in enumerate(reports, 1):
        print(f"Writing {name} report ({idx} of {len(reports)})")
        df.coalesce(1).write.csv(f"reports/{name}", header=True, mode="overwrite")


if __name__ == "__main__":
    main()
