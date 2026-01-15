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

spark = get_spark_session("EX6_Alerts")

# סכימה לנתונים המועשרים (מה שיצרנו בתרגיל 5)
schema = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("car_id", T.IntegerType()),
    T.StructField("driver_id", T.IntegerType()),
    T.StructField("brand_name", T.StringType()),
    T.StructField("model_name", T.StringType()),
    T.StructField("color_name", T.StringType()),
    T.StructField("speed", T.IntegerType()),
    T.StructField("rpm", T.IntegerType()),
    T.StructField("gear", T.IntegerType()),
    T.StructField("expected_gear", T.IntegerType())
])

# קריאה מ-Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "samples-enriched") \
    .option("startingOffsets", "latest") \
    .load() \
    .select(F.from_json(F.col("value").cast("string"), schema).alias("data")).select("data.*")

# לוגיקה לסינון התראות (נהיגה מסוכנת)
alerts_df = df.filter(
    (F.col("speed") > 120) | 
    (F.col("expected_gear") != F.col("gear")) | 
    (F.col("rpm") > 6000)
)

# כתיבה לטופיק התראות
query = alerts_df.selectExpr("to_json(struct(*)) AS value") \
    .writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("topic", "alert-data") \
    .option("checkpointLocation", "s3a://spark/checkpoints/ex6") \
    .start()

query.awaitTermination()