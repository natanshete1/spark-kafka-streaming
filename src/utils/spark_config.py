import os
from pyspark.sql import SparkSession


KAFKA_SERVERS = "course-kafka:9092"

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"  
MINIO_SECRET_KEY = "minioadmin"  

def get_spark_session(app_name):
    """
    Creates and returns a SparkSession with all necessary dependencies
    for Kafka and MinIO (S3).
    """
    print(f"Initializing Spark Session for: {app_name}...")
    
    builder = SparkSession.builder \
        .appName(app_name) \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,org.apache.hadoop:hadoop-aws:3.3.4") \
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.sql.streaming.checkpointLocation", f"s3a://spark/checkpoints/{app_name}") \
        .config("spark.sql.shuffle.partitions", "5")

    return builder.getOrCreate()