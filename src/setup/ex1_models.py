import sys
import os
# --- שורות הקסם לתיקון הייבוא ---
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(os.path.dirname(current_dir)) # הולך אחורה לתיקייה הראשית
sys.path.append(parent_dir)
# -------------------------------

from src.utils.spark_config import get_spark_session
from pyspark.sql import types as T

spark = get_spark_session("EX1_ModelCreation")

data = [
    (1, "Mazda", "3"),
    (2, "Mazda", "6"),
    (3, "Toyota", "Corolla"),
    (4, "Hyundai", "i20"),
    (5, "Kia", "Sportage"),
    (6, "Kia", "Rio"),
    (7, "Kia", "Picanto")
]

schema = T.StructType([
    T.StructField("model_id", T.IntegerType(), False),
    T.StructField("car_brand", T.StringType(), False),
    T.StructField("car_model", T.StringType(), False)
])

df = spark.createDataFrame(data, schema)
df.write.mode("overwrite").parquet("s3a://spark/data/dims/car_models")
print("Written car models to S3")