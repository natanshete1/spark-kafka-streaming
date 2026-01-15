# src/streaming/ex5_enrichment.py
import sys
import os

# --- שורות הקסם לתיקון הייבוא ---
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(os.path.dirname(current_dir))
sys.path.append(parent_dir)
# -------------------------------

from src.utils.spark_config import get_spark_session
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark = get_spark_session("EX5_Enrichment")

# קריאת הטבלאות הסטטיות
models_df = spark.read.parquet("s3a://spark/data/dims/car_models")
colors_df = spark.read.parquet("s3a://spark/data/dims/car_colors")
cars_df = spark.read.parquet("s3a://spark/data/dims/cars")

kafka_schema = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("car_id", T.IntegerType()),
    T.StructField("speed", T.IntegerType()),
    T.StructField("rpm", T.IntegerType()),
    T.StructField("gear", T.IntegerType())
])

stream_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "sensors-sample") \
    .option("startingOffsets", "latest") \
    .load()

parsed_df = stream_df.select(F.from_json(F.col("value").cast("string"), kafka_schema).alias("data")).select("data.*")

enriched_df = parsed_df \
    .join(cars_df, "car_id", "left") \
    .join(models_df, "model_id", "left") \
    .join(colors_df, "color_id", "left") \
    .withColumn("expected_gear", F.round(F.col("speed") / 30).cast("int"))

final_df = enriched_df.select(
    "event_id", "event_time", "car_id", "driver_id", 
    F.col("car_brand").alias("brand_name"), 
    F.col("car_model").alias("model_name"), 
    "color_name", "speed", "rpm", "gear", "expected_gear"
)

query = final_df.selectExpr("to_json(struct(*)) AS value") \
    .writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("topic", "samples-enriched") \
    .option("checkpointLocation", "s3a://spark/checkpoints/ex5") \
    .start()

query.awaitTermination()