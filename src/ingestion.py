
def read_data(spark):
    print("Starting data ingestion...")

    hour_df = spark.read.csv(
        "data/hour.csv",
        header=True,
        inferSchema=True
    )

    day_df = spark.read.csv(
        "data/day.csv",
        header=True,
        inferSchema=True
    )

    print("Hourly records:", hour_df.count())
    print("Daily records:", day_df.count())

    return hour_df, day_df
