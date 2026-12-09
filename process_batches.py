
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    when,
    lit,
    round,
    abs
)


BRONZE_PATH = "hdfs:///user/kaustubh/uber_data/bronze/trips"

SILVER_PATH = "hdfs:///user/kaustubh/uber_data/silver/trips"

REJECTED_PATH = "hdfs:///user/kaustubh/uber_data/rejected/trips"

STAGING_PATH = "hdfs:///user/kaustubh/uber_data/staging/processing"




if len(sys.argv) != 2:
    print("Usage: python process_batches.py <batch_id>")
    sys.exit(1)

batch_id = sys.argv[1]

if not batch_id.startswith("batch_") or not batch_id[6:].isdigit():
    print("Invalid batch ID")
    sys.exit(1)

BRONZE_BATCH_PATH = f"{BRONZE_PATH}/batch_id={batch_id}"

SILVER_BATCH_PATH = f"{SILVER_PATH}/batch_id={batch_id}"

REJECTED_BATCH_PATH = f"{REJECTED_PATH}/batch_id={batch_id}"

STAGING_BATCH_PATH = f"{STAGING_PATH}/batch_id={batch_id}"

STAGING_SILVER_PATH = f"{STAGING_BATCH_PATH}/silver"

STAGING_REJECTED_PATH = f"{STAGING_BATCH_PATH}/rejected"



# 3. Create Spark session

spark = (
    SparkSession.builder
    .appName(f"UberBatchProcessing_{batch_id}")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


try:

    print(f"\nStarting Processing: {batch_id}")

    # 4. Read requested batch from Bronze

    df = spark.read.parquet(BRONZE_BATCH_PATH)

    input_count = df.count()

    print("Input Records:", input_count)

    if input_count != 50000:
        raise ValueError(
            f"Expected 50000 records, received {input_count}"
        )



    type_mapping = {
        "trip_start_timestamp": "timestamp",
        "trip_end_timestamp": "timestamp",
        "trip_seconds": "int",
        "trip_miles": "double",
        "percent_time_chicago": "double",
        "percent_distance_chicago": "double",
        "pickup_census_tract": "long",
        "dropoff_census_tract": "long",
        "pickup_community_area": "int",
        "dropoff_community_area": "int",
        "fare": "double",
        "tip": "int",
        "additional_charges": "double",
        "trip_total": "double",
        "shared_trip_authorized": "boolean",
        "shared_trip_match": "boolean",
        "trips_pooled": "int",
        "pickup_centroid_latitude": "double",
        "pickup_centroid_longitude": "double",
        "dropoff_centroid_latitude": "double",
        "dropoff_centroid_longitude": "double"
    }

    for column_name, data_type in type_mapping.items():

        df = df.withColumn(
            column_name,
            col(column_name).cast(data_type)
        )



    invalid_condition = (
        col("trip_id").isNull()
        | col("trip_seconds").isNull()
        | (col("trip_seconds") <= 0)
        | (
            col("trip_miles").isNotNull()
            & (col("trip_miles") <= 0)
        )
        | (
            col("fare").isNotNull()
            & (col("fare") < 0)
        )
        | (
            col("trip_total").isNotNull()
            & (col("trip_total") <= 0)
        )
        | col("trip_start_timestamp").isNull()
        | (
            col("tip").isNotNull()
            & (col("tip") < 0)
        )
    )



    processed_df = (
        df
        .withColumn(
            "duration_minutes",
            col("trip_seconds") / 60
        )
        .withColumn(
            "fare_per_mile",
            when(
                col("trip_miles") > 0,
                col("fare") / col("trip_miles")
            )
        )
        .withColumn(
            "processing_timestamp",
            current_timestamp()
        )
    )



    all_financial_present = (
        col("fare").isNotNull()
        & col("tip").isNotNull()
        & col("additional_charges").isNotNull()
        & col("trip_total").isNotNull()
    )

    processed_df = (
        processed_df
        .withColumn(
            "calculated_total",
            when(
                all_financial_present,
                round(
                    col("fare")
                    + col("tip")
                    + col("additional_charges"),
                    2
                )
            )
        )
        .withColumn(
            "financial_check_status",
            when(
                ~all_financial_present,
                lit("INCOMPLETE")
            )
            .when(
                abs(
                    col("trip_total") - col("calculated_total")
                ) <= 0.01,
                lit("MATCH")
            )
            .otherwise(lit("MISMATCH"))
        )
    )


    # 9. Separate valid and rejected records

    valid_df = processed_df.filter(
        ~invalid_condition
    )

    rejected_df = (
        processed_df
        .filter(invalid_condition)
        .withColumn(
            "rejection_reason",
            lit("Failed initial data quality checks")
        )
    )


    # 10. Count and reconcile records

    valid_count = valid_df.count()

    rejected_count = rejected_df.count()

    print("Valid Records:", valid_count)

    print("Rejected Records:", rejected_count)

    if valid_count + rejected_count != input_count:
        raise RuntimeError("Record Count failed")


    # 11. Write valid records to Silver

    print("\nWriting valid records to Silver...")

    valid_df.write \
        .format("parquet") \
        .mode("errorifexists") \
        .save(SILVER_BATCH_PATH)


    # 12. Write rejected records separately

    if rejected_count > 0:

        print("Writing rejected records...")

        rejected_df.write \
            .format("parquet") \
            .mode("errorifexists") \
            .save(REJECTED_BATCH_PATH)


    # 13. Processing summary

    print("\n========== PROCESSING SUMMARY ==========")

    print("Batch ID:", batch_id)

    print("Input Records:", input_count)

    print("Valid Records:", valid_count) 

    print("Rejected Records:", rejected_count)

    print(
        "Reconciliation:",
        valid_count + rejected_count == input_count
    )

    print("\nBATCH PROCESSING COMPLETED")


except Exception as e:

    print("\nBATCH PROCESSING FAILED:", str(e))

    raise


finally:

    spark.stop()
