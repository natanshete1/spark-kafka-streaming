import sys
import os


current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(os.path.dirname(current_dir))
sys.path.append(parent_dir)


from src.utils.spark_config import get_spark_session, KAFKA_SERVERS
from pyspark.sql import functions as F
from pyspark.sql import types as T

# שם האפליקציה
spark = get_spark_session("EX5_Enrichment")
spark.sparkContext.setLogLevel("ERROR") # Silences unnecessary logs

# 1. Loading static data from S3
cars_df = spark.read.parquet("s3a://spark/data/dims/cars")
models_df = spark.read.parquet("s3a://spark/data/dims/car_models")
colors_df = spark.read.parquet("s3a://spark/data/dims/car_colors")

# 2. Setting up the schema for reading from Kafka
input_schema = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("car_id", T.IntegerType()),
    T.StructField("speed", T.IntegerType()),
    T.StructField("rpm", T.IntegerType()),
    T.StructField("gear", T.IntegerType())
])

# 3. Reading the Stream from Kafka
raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_SERVERS) \
    .option("subscribe", "cars") \
    .option("startingOffsets", "latest") \
    .load()

parsed_df = raw_df.select(
    F.from_json(F.col("value").cast("string"), input_schema).alias("data")
).select("data.*")

# 4. Performing a Join
enriched_df = parsed_df \
    .join(cars_df, "car_id") \
    .join(models_df, "model_id") \
    .join(colors_df, "color_id") \
    .select(
        "event_id", "event_time", "car_id", "driver_id",
        "car_brand",  
        "car_model",  
        "color_name",
        "speed", "rpm", "gear"
    )

# Predicted gear calculation
final_df = enriched_df.withColumn(
    "expected_gear",
    F.when(F.col("speed") < 30, 1)
     .when(F.col("speed") < 60, 2)
     .when(F.col("speed") < 90, 3)
     .when(F.col("speed") < 120, 4)
     .when(F.col("speed") < 150, 5)
     .otherwise(6)
)

# 5. Writing back to Kafka
print("Starting streaming query...")
query = final_df.selectExpr("to_json(struct(*)) AS value") \
    .writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_SERVERS) \
    .option("topic", "samples-enriched") \
    .option("checkpointLocation", "s3a://spark/checkpoints/ex5") \
    .start()

query.awaitTermination()