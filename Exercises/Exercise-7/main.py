from pyspark.sql import SparkSession
import pyspark.sql.functions as F
import zipfile


def read_zip_csv(spark, zip_path):
    with zipfile.ZipFile(zip_path) as z:
        csv_name = z.namelist()[0]
        with z.open(csv_name) as f:
            content = f.read().decode("utf-8")
        rdd = spark.sparkContext.parallelize(content.splitlines())
        return spark.read.csv(rdd, header=True, inferSchema=True)


def add_source_column(df, file_name):
    return df.withColumn("source_file", F.lit(file_name))


def add_date_column(df):
    return df.withColumn(
        "file_date",
        F.to_date(F.regexp_extract(F.col("source_file"), r"(\d{4}-\d{2}-\d{2})", 1)),
    )


def add_brand_column(df):
    return df.withColumn(
        "brand",
        F.when(
            F.instr(F.col("model"), " ") > 0, F.split(F.col("model"), " ")[0]
        ).otherwise(F.lit("unknown")),
    )


def add_ranked_column(spark, df):
    secondary_df = df.select("model", "capacity_bytes").distinct()
    secondary_df.createOrReplaceTempView("capacity_ranking")
    ranked_df = spark.sql(
        """
        SELECT 
            model,
            capacity_bytes,
            DENSE_RANK() OVER (ORDER BY capacity_bytes DESC) AS storage_ranking
        FROM capacity_ranking
    """
    )

    df = df.join(ranked_df, on="model").drop(ranked_df["capacity_bytes"])
    return df


def add_primary_key(df):
    return df.withColumn(
        "primary_key", F.md5(F.concat_ws("-", F.col("serial_number"), F.col("date")))
    )


def main():
    spark = SparkSession.builder.appName("Exercise7").enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    df = read_zip_csv(
        spark,
        "data/hard-drive-2022-01-01-failures.csv.zip",
    )

    df = add_source_column(df, "hard-drive-2022-01-01-failures")

    df = add_date_column(df)

    df = add_brand_column(df)

    df = add_ranked_column(spark, df)

    df = add_primary_key(df)

    df.orderBy(F.col("storage_ranking").asc()).select(
        [
            "primary_key",
            "source_file",
            "file_date",
            "model",
            "brand",
            "capacity_bytes",
            "storage_ranking",
        ]
    ).show(truncate=False)


if __name__ == "__main__":
    main()
