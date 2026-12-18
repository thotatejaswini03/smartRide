
from pyspark.sql.functions import col, when, sum as spark_sum


# 1. DATA VALIDATION
def validate_data(hour_df):

    print("\nStarting data validation...")

    total_records = hour_df.count()
    print("Total records:", total_records)

    # Check null values
    null_counts = hour_df.select([
        spark_sum(col(c).isNull().cast("int")).alias(c)
        for c in hour_df.columns
    ])

    print("\nNull values:")
    null_counts.show()

    # Check duplicates
    duplicate_count = total_records - hour_df.distinct().count()
    print("Duplicate records:", duplicate_count)

    # Check negative rentals
    invalid_records = hour_df.filter(col("cnt") < 0).count()
    print("Negative rental records:", invalid_records)

    # Check rental count mismatch
    mismatch_count = hour_df.filter(
        col("cnt") != col("casual") + col("registered")
    ).count()

    print("Rental count mismatches:", mismatch_count)

    print("Data validation completed.")

    return hour_df


# 2. DATA TRANSFORMATION
def transform_data(hour_df):

    print("\nStarting data transformation...")

    # Narrow transformations: select and filter
    transformed_df = hour_df.select(
        "instant",
        "dteday",
        "season",
        "hr",
        "workingday",
        "weathersit",
        "temp",
        "hum",
        "windspeed",
        "casual",
        "registered",
        "cnt"
    )

    transformed_df = transformed_df.filter(
        (col("hr").between(0, 23)) &
        (col("cnt") >= 0)
    )

    # Add derived columns
    transformed_df = transformed_df.withColumn(
        "season_name",
        when(col("season") == 1, "Spring")
        .when(col("season") == 2, "Summer")
        .when(col("season") == 3, "Fall")
        .when(col("season") == 4, "Winter")
    )

    transformed_df = transformed_df.withColumn(
        "weather_description",
        when(col("weathersit") == 1, "Clear")
        .when(col("weathersit") == 2, "Mist/Cloudy")
        .when(col("weathersit") == 3, "Light Rain/Snow")
        .when(col("weathersit") == 4, "Heavy Rain/Snow")
    )

    transformed_df = transformed_df.withColumn(
        "day_type",
        when(col("workingday") == 1, "Working Day")
        .otherwise("Non-Working Day")
    )

    print("Records after transformation:", transformed_df.count())

    transformed_df.show(5)

    print("Data transformation completed.")

    return transformed_df


# 3. HOURLY AND DAILY DATA JOIN
def join_data(transformed_df, day_df):

    print("\nStarting hourly and daily data join...")

    daily_df = day_df.select(
        col("dteday"),
        col("temp").alias("daily_temp"),
        col("hum").alias("daily_humidity"),
        col("cnt").alias("daily_total_rentals")
    )

    final_df = transformed_df.join(
        daily_df,
        on="dteday",
        how="inner"
    )

    print("Records after join:", final_df.count())

    final_df.show(5)

    print("Data joining completed.")

    return final_df
