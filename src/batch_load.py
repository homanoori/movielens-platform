from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, DoubleType, LongType
)

spark = (
    SparkSession.builder
    .appName("batch-load")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)

schema = StructType([
    StructField("userId", IntegerType()),
    StructField("movieId", IntegerType()),
    StructField("rating", DoubleType()),
    StructField("timestamp", LongType()),
])

ratings = spark.read.csv(
    "data/ml-32m/ratings.csv", header=True, schema=schema
)

ratings = ratings.withColumn("event_time", F.timestamp_seconds("timestamp"))
ratings = ratings.withColumn("year", F.year("event_time"))

ratings.printSchema()
ratings.show(5)

ratings.write.mode("overwrite").partitionBy("year").parquet("data/parquet/ratings")

saved = spark.read.parquet("data/parquet/ratings")
print("Rows saved:", saved.count())

spark.stop()