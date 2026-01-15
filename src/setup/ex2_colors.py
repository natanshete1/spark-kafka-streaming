import sys
import os

# --- שורות הקסם לתיקון הייבוא (כדי שנוכל לגשת ל-utils) ---
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(os.path.dirname(current_dir))
sys.path.append(parent_dir)
# --------------------------------------------------------

from src.utils.spark_config import get_spark_session
from pyspark.sql import types as T

spark = get_spark_session("EX2_ColorCreation")

# הגדרת הנתונים לפי הטבלה בתרגיל
data = [
    (1, "Black"),
    (2, "Red"),
    (3, "Gray"),
    (4, "White"),
    (5, "Green"),
    (6, "Blue"),
    (7, "Pink")
]

schema = T.StructType([
    T.StructField("color_id", T.IntegerType(), False),
    T.StructField("color_name", T.StringType(), False)
])

df = spark.createDataFrame(data, schema)

# כתיבה ל-S3
output_path = "s3a://spark/data/dims/car_colors"
df.write.mode("overwrite").parquet(output_path)

print(f"Written car colors to {output_path}")