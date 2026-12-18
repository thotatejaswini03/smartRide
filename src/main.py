
import os
import sys
from getpass import getpass

from pyspark.sql import SparkSession

# Import project modules
from ingestion import read_data
from processing import validate_data, transform_data, join_data
from analysis import analyze_data
from load_to_postgres import load_to_postgres


def main():

    # Configure Python for Spark workers
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    # PostgreSQL JDBC driver
    jdbc_jar = (
        r"C:\Users\Dell\.ivy2.5.2\cache\org.postgresql"
        r"\postgresql\jars\postgresql-42.7.7.jar"
    )

    # Create SparkSession
    spark = (
        SparkSession.builder
        .appName("SmartRide_ETL_Pipeline")
        .master("local[*]")
        .config("spark.driver.extraClassPath", jdbc_jar)
        .config("spark.executor.extraClassPath", jdbc_jar)
        .getOrCreate()
    )

    try:

        print("\n========== SMARTRIDE ETL PIPELINE ==========")

        # STEP 1: DATA INGESTION
        hour_df, day_df = read_data(spark)

        # STEP 2: DATA VALIDATION
        validated_df = validate_data(hour_df)

        # STEP 3: DATA TRANSFORMATION
        transformed_df = transform_data(validated_df)

        # STEP 4: DATA JOINING
        final_df = join_data(transformed_df, day_df)

        # STEP 5: DATA ANALYSIS
        analyze_data(final_df)

        # STEP 6: LOAD DATA INTO POSTGRESQL
        password = getpass("Enter PostgreSQL password: ")

        load_to_postgres(final_df, password)

        print("\n========== PIPELINE COMPLETED SUCCESSFULLY ==========")

    except Exception as e:

        print("\nETL PIPELINE FAILED!")
        print("Error:", e)

        raise

    finally:

        spark.stop()
        print("SparkSession stopped.")


if __name__ == "__main__":
    main()
