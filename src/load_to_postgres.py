def load_to_postgres(final_df, password):

    print("\nStarting PostgreSQL data loading...")

    jdbc_url = "jdbc:postgresql://localhost:5432/smartride"

    jdbc_properties = {
        "user": "postgres",
        "password": password,
        "driver": "org.postgresql.Driver"
    }

    final_df.write \
        .jdbc(
            url=jdbc_url,
            table="hourly_bike_rentals",
            mode="overwrite",
            properties=jdbc_properties
        )

    print("Data successfully loaded into PostgreSQL!")
    print("Target table: hourly_bike_rentals")