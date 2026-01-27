import sys
import os


current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(os.path.dirname(current_dir))
sys.path.append(parent_dir)

from src.utils.spark_config import get_spark_session, KAFKA_SERVERS
from pyspark.sql import functions as F
from pyspark.sql import types as T

# initialization
spark = get_spark_session("EX7_Counter")
spark.sparkContext.setLogLevel("ERROR")

# 1. Schema definition (same as what comes out of ex6, including the message)
alerts_schema = T.StructType([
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
    T.StructField("expected_gear", T.IntegerType()),
    T.StructField("message", T.StringType())
])

# 2. Reading from the 'alerts' topic
print("Listening to 'alerts' topic...")
raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_SERVERS) \
    .option("subscribe", "alerts") \
    .option("startingOffsets", "earliest") \
    .load()

parsed_df = raw_df.select(
    F.from_json(F.col("value").cast("string"), alerts_schema).alias("data")
).select("data.*")

# 3. Aggregation: Count notifications by manufacturer in one-minute time windows
# Convert to Timestamp to allow time calculations
windowed_counts = parsed_df \
    .withColumn("timestamp", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss")) \
    .withWatermark("timestamp", "10 minutes") \
    .groupBy(
        F.window("timestamp", "1 minute"),
        "car_brand"
    ) \
    .count() \
    .select("window.start", "window.end", "car_brand", "count") \
    .orderBy("window.start")

# 4. Writing the results to the screen (console)
print("Writing results to console...")
query = windowed_counts.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .option("checkpointLocation", "s3a://spark/checkpoints/ex7") \
    .start()

query.awaitTermination()