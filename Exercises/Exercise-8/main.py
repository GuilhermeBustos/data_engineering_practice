import duckdb


def create_table_statement(conn, query):
    conn.execute(query)


def insert_data_statement(conn, table, file_name):
    conn.execute(
        f"""
            COPY {table} FROM '{file_name}' (
                HEADER TRUE,
                DELIMITER ',',
                NULL ''
            )
        """
    )


def run_analytics(conn):
    eletric_cars_per_city = conn.execute(
        """
            SELECT
                COUNT(*) AS car_count,
                City
            FROM
            electric_cars
            GROUP BY
                City
            ORDER BY 
                car_count DESC
            LIMIT 10
    """
    ).fetchdf()
    print("=" * 20, "10 electric cars more common per city:", "=" * 20)
    print(eletric_cars_per_city, "\n")

    most_popular_vehicles = conn.execute(
        """
            SELECT
                Make AS Manufacturer,
                Model,
                COUNT(*) AS model_count
            FROM
            electric_cars
            GROUP BY
                Make,
                Model
            ORDER BY
                model_count DESC
            LIMIT 3
    """
    ).fetchdf()
    print("=" * 20, "3 most popular electric car:", "=" * 20)
    print(most_popular_vehicles, "\n")

    most_popular_vehicles_per_postal_code = conn.execute(
        """
            SELECT
                "Postal Code",
                Model,
                model_count
            FROM
            (
                SELECT
                    "Postal Code",
                    Model,
                    COUNT(Model) AS model_count,
                    RANK() OVER(
                        PARTITION BY "Postal Code"
                        ORDER BY COUNT(Model) DESC
                    ) AS rank
                FROM
                electric_cars
                GROUP BY
                    "Postal Code",
                    Model
            )
            WHERE
                rank = 1
            ORDER BY
                model_count DESC
            LIMIT 20
    """
    ).fetchdf()
    print("=" * 20, "Most popular electric cars per postal code:", "=" * 20)
    print(most_popular_vehicles_per_postal_code, "\n")

    electric_cars_per_model_year = conn.execute(
        """
            SELECT
                COUNT(*) AS car_count,
                "Model Year"
            FROM
            electric_cars
            GROUP BY
                "Model Year"
            ORDER BY
                car_count
            LIMIT 20
    """
    ).fetchdf()
    print(electric_cars_per_model_year, "\n")

    print("=" * 20, "Generating parquet files for each model year", "=" * 20)
    conn.execute(
        """
            COPY (
                SELECT
                    COUNT(*) AS car_count,
                    "Model Year"
                FROM
                electric_cars
                GROUP BY
                    "Model Year"
            ) TO 'data/' (FORMAT PARQUET, PARTITION_BY ("Model Year"), OVERWRITE_OR_IGNORE TRUE)
    """
    )


def main():
    create_table_query = """
        CREATE TABLE electric_cars (
            "VIN" VARCHAR(20),
            "County" VARCHAR(60),
            "City" VARCHAR(120),
            "State" VARCHAR(10),
            "Postal Code" INTEGER,
            "Model Year" INTEGER,
            "Make" VARCHAR(40),
            "Model" VARCHAR(60),
            "Electric Vehicle Type" TEXT,
            "Clean Alternative Fuel Vehicle (CAFV) Eligibility" TEXT,
            "Electric Range" INTEGER,
            "Base MSRP" INTEGER,
            "Legislative District" INTEGER,
            "DOL Vehicle ID" BIGINT,
            "Vehicle Location" TEXT,
            "Electric Utility" TEXT,
            "2020 Census Tract" BIGINT
        )
    """

    with duckdb.connect() as conn:
        create_table_statement(conn, create_table_query)
        insert_data_statement(
            conn, "electric_cars", "data/Electric_Vehicle_Population_Data.csv"
        )
        run_analytics(conn)


if __name__ == "__main__":
    main()
