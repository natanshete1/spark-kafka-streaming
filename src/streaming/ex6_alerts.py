import sys
import os

current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(os.path.dirname(current_dir))
sys.path.append(parent_dir)

from src.utils.spark_config import get_spark_session, KAFKA_SERVERS
from pyspark.sql import functions as F
from pyspark.sql import types as T

# Session initialization
spark = get_spark_session("EX6_Alerts")
spark.sparkContext.setLogLevel("ERROR")

# 1. Schema definition (corresponds to what is output from ex5)
enriched_schema = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("car_id", T.IntegerType()),
    T.StructField("driver_id", T.StringType()),
    T.StructField("car_brand", T.StringType()),
    T.StructField("car_model", T.StringType()),
    T.StructField("color_name", T.StringType()),
    T.StructField("speed", T.IntegerType()),
    T.StructField("rpm", T.IntegerType()),
    T.StructField("gear", T.IntegerType()),
    T.StructField("expected_gear", T.IntegerType())
])

# 2. Reading from the topic (samples-enriched)
print("Listening to 'samples-enriched' topic...")
raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_SERVERS) \
    .option("subscribe", "samples-enriched") \
    .option("startingOffsets", "latest") \
    .load()

# Convert from JSON to table
parsed_df = raw_df.select(
    F.from_json(F.col("value").cast("string"), enriched_schema).alias("data")
).select("data.*")

# 3. Business Logic: Alert Filtering (Speed ​​over 120)
alerts_df = parsed_df.filter(F.col("speed") > 120)

# Adding a Message column
alerts_df = alerts_df.withColumn(
    "message", 
    F.concat(
        F.lit("SPEEDING ALERT: Driver "), 
        F.col("driver_id"), 
        F.lit(" is driving at "), 
        F.col("speed"), 
        F.lit(" km/h in a "), 
        F.col("color_name"), 
        F.lit(" "), 
        F.col("car_brand")
    )
)

# 4. Writing alerts for a new topic
print("Writing alerts to 'alerts' topic...")
query = alerts_df.selectExpr("to_json(struct(*)) AS value") \
    .writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_SERVERS) \
    .option("topic", "alerts") \
    .option("checkpointLocation", "s3a://spark/checkpoints/ex6") \
    .start()

query.awaitTermination()