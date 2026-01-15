import sys
import os

# --- שורות הקסם לתיקון הייבוא ---
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(os.path.dirname(current_dir))
sys.path.append(parent_dir)
# -------------------------------

from src.utils.spark_config import get_spark_session
from pyspark.sql import functions as F

spark = get_spark_session("EX3_CarsGenerator")

# יצירת 20 שורות (רכבים)
df = spark.range(20)

# יצירת עמודות רנדומליות לפי הלוגיקה שנדרשה בתרגיל
cars_df = df.select(
    (F.round(F.rand() * 8999999) + 1000000).cast("int").alias("car_id"),     # 7 digits
    (F.round(F.rand() * 899999999) + 100000000).cast("int").alias("driver_id"), # 9 digits
    (F.round(F.rand() * 6) + 1).cast("int").alias("model_id"),               # 1 to 7
    (F.round(F.rand() * 6) + 1).cast("int").alias("color_id")                # 1 to 7
)

# כתיבה ל-S3
output_path = "s3a://spark/data/dims/cars"
cars_df.write.mode("overwrite").parquet(output_path)

print(f"Generated 20 cars to {output_path}")