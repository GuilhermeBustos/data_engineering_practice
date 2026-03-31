import polars as pl


def main():
    # "65BC2A1FC12CFFA4","classic_bike","2023-06-28 18:21:26","2023-06-28 18:56:06","Cottage Grove Ave & 51st St","TA1309000067","Cottage Grove Ave & 51st St","TA1309000067",41.803038,-87.606615,41.803038,-87.606615,"member"
    pl_schema = {
        "ride_id": pl.Utf8,
        "rideable_type": pl.Utf8,
        "started_at": pl.Datetime,
        "ended_at": pl.Datetime,
        "start_station_name": pl.Utf8,
        "start_station_id": pl.Utf8,
        "end_station_name": pl.Utf8,
        "end_station_id": pl.Utf8,
        "start_lat": pl.Float64,
        "start_lng": pl.Float64,
        "end_lat": pl.Float64,
        "end_lng": pl.Float64,
        "member_casual": pl.Utf8,
    }

    lf = pl.scan_csv("data/202306-divvy-tripdata.csv", schema_overrides=pl_schema)

    q1 = (
        lf.group_by(pl.col("started_at").dt.date().alias("date"))
        .agg(pl.len().alias("ride_count"))
        .sort("date")
    )
    print(q1.head(10).collect())

    q2 = (
        q1.group_by(pl.col("date").dt.week().alias("week"))
        .agg(
            [
                pl.col("ride_count").mean().alias("ride_avg"),
                pl.col("ride_count").max().alias("ride_max"),
                pl.col("ride_count").min().alias("ride_min"),
            ]
        )
        .sort("week")
    )
    print(q2.collect())

    q3 = (
        q1.with_columns(
            pl.col("ride_count").cast(pl.Int64),
            pl.col("ride_count").shift(7).cast(pl.Int64).alias("last_week_count"),
        )
        .with_columns(
            (pl.col("ride_count") - pl.col("last_week_count")).alias("7d_difference")
        )
        .sort("date")
    )
    with pl.Config(tbl_rows=-1, tbl_cols=-1):
        print(q3.collect())


if __name__ == "__main__":
    main()
