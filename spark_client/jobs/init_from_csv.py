import os
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, IntegerType, FloatType, LongType

SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")

def main():
    spark = SparkSession.builder \
        .appName("InitHistoryFromCSV") \
        .master(SPARK_MASTER) \
        .config("spark.cores.max", "2") \
        .config("spark.executor.memory", "2G") \
        .config("spark.executor.cores", "1") \
        .getOrCreate()

    # Define schema matching streaming_ratings.csv
    schema = StructType() \
        .add("user_id", IntegerType()) \
        .add("movie_id", IntegerType()) \
        .add("rating", FloatType()) \
        .add("timestamp", LongType())

    # Read CSV file from HDFS
    df = spark.read.csv("hdfs://namenode:9000/tmp/streaming_ratings.csv", header=True, schema=schema)
    
    # Write to HDFS as parquet
    df.write.mode("overwrite").parquet("hdfs://namenode:9000/movies_recommendation/history_data")
    
    print(f"✅ Successfully wrote {df.count()} records to HDFS")
    spark.stop()

if __name__ == "__main__":
    main()
