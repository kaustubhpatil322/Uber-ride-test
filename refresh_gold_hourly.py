
from pyspark.sql import SparkSession 
from pyspark.sql.functions import * 

SILVER_PATH = "hdfs:///user/kaustubh/uber_data/silver/trips"
GOLD_PATH = "hdfs:///user/kaustubh/uber_data/gold/trips_by_hour"

spark= SparkSession.builder \
        .appName("UberGoldHourlyRefresh")\
        .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

try:
    print("Reading complete silver data...")
    df = spark.read.parquet(SILVER_PATH)
    print("Silver Records: ", df.count())
    hourly_df = df\
                .withColumn(
                    "trip_hour",
                    date_trunc("hour" , col("trip_start_timestamp"))
                )\
                .groupBy("trip_hour")\
                .agg(
                    count("*").alias("total_trips"),
                    round(avg("fare") , 2).alias("avg_fare"),
                    round(avg("trip_miles") , 2).alias("avg_trip_miles"),
                    round(avg("trip_total") , 2).alias("avg_trip_total"),
                    round(avg("duration_minutes") , 2).alias("avg_duration_minutes")
                )\
                .withColumn("year" , year(col("trip_hour")))\
                .withColumn("month" , month(col("trip_hour")))

    print("hourly records:", hourly_df.count())

    #Overwrite the partitions in new dataframe
    spark.conf.set(
        "spark.sql.sources.partitionOverwriteMode",
        "dynamic"
    )

    print("Refreshing Gold Partitions...")

    hourly_df.write\
            .format("parquet")\
            .mode("Overwrite")\
            .partitionBy("year" , "month")\
            .save(GOLD_PATH)
    print("GOLD REFRESH COMPLETED")
    hourly_df.orderBy("trip_hour").show(10 , truncate=False)
except Exception as e:
    print("GOLD REFRESH FAILED:" , str(e))
    raise 
finally:
    spark.stop()







