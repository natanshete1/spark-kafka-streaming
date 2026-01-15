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

spark = get_spark_session("EX7_Counter")

# סכימה לקריאת ההתראות
schema = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("color_name", T.StringType()),
    T.StructField("speed", T.IntegerType()),
    T.StructField("rpm", T.IntegerType()),
    T.StructField("gear", T.IntegerType())
    # ניתן להוסיף עוד שדות אם רוצים, אבל אלו נדרשים לתרגיל
])

# קריאה והוספת Timestamp לעיבוד חלון זמן
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "alert-data") \
    .option("startingOffsets", "latest") \
    .load() \
    .select(F.from_json(F.col("value").cast("string"), schema).alias("data"), F.col("timestamp")) \
    .select("data.*", "timestamp") 

# אגרגציות בחלון של 15 דקות
agg_df = df \
    .withWatermark("timestamp", "15 minutes") \
    .groupBy(F.window(F.col("timestamp"), "15 minutes")) \
    .agg(
        F.count("*").alias("num_of_rows"),
        F.count(F.when(F.col("color_name") == "Black", True)).alias("num_of_black"),
        F.count(F.when(F.col("color_name") == "White", True)).alias("num_of_white"),
        F.count(F.when(F.col("color_name") == "Silver", True)).alias("num_of_silver"),
        F.max("speed").alias("maximum_speed"),
        F.max("gear").alias("maximum_gear"),
        F.max("rpm").alias("maximum_rpm")
    )

# הדפסה לקונסול
query = agg_df.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()