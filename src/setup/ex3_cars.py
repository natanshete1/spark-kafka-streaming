import sys
import os


current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(os.path.dirname(current_dir))
sys.path.append(parent_dir)
# -------------------------------

from src.utils.spark_config import get_spark_session
from pyspark.sql import functions as F

spark = get_spark_session("EX3_CarsGenerator")

# creating 20 cars
df = spark.range(20)

# creating columns-ID (1 to 20)
cars_df = df.select(
    (F.col("id") + 1).cast("int").alias("car_id"),             # IDs: 1-20
    (F.col("id") + 1000).cast("string").alias("driver_id"),    # Driver IDs: 1000-1020
    (F.round(F.rand() * 6) + 1).cast("int").alias("model_id"),
    (F.round(F.rand() * 6) + 1).cast("int").alias("color_id")
)


output_path = "s3a://spark/data/dims/cars"
cars_df.write.mode("overwrite").parquet(output_path)

print(f"Generated 20 cars (IDs 1-20) to {output_path}")