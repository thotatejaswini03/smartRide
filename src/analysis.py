from pyspark.sql.functions import sum, avg, count, col


def analyze_data(final_df):

    print("\nStarting data analysis...")

    # 1. Hourly rental analysis
    print("\nTotal rentals by hour:")

    hourly_analysis = final_df.groupBy("hr").agg(
        sum("cnt").alias("total_rentals"),
        avg("cnt").alias("average_rentals"),
        count("*").alias("record_count")
    ).orderBy(col("total_rentals").desc())

    hourly_analysis.show(24)

    # 2. Seasonal rental analysis
    print("\nTotal rentals by season:")

    seasonal_analysis = final_df.groupBy("season_name").agg(
        sum("cnt").alias("total_rentals"),
        avg("cnt").alias("average_rentals")
    ).orderBy(col("total_rentals").desc())

    seasonal_analysis.show()

    # 3. Working day analysis
    print("\nRentals by day type:")

    day_analysis = final_df.groupBy("day_type").agg(
        sum("cnt").alias("total_rentals"),
        avg("cnt").alias("average_rentals")
    ).orderBy(col("total_rentals").desc())

    day_analysis.show()

    print("Data analysis completed.")