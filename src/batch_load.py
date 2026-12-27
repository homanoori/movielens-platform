from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, DoubleType, LongType
)

spark = (
    SparkSession.builder
    .appName("batch-load")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

schema = StructType([
    StructField("userId", IntegerType()),
    # TODO 1: add movieId, rating and timestamp, in that order
    StructField("movieId", IntegerType()),
    StructField("rating", DoubleType()),
    StructField("timestamp", LongType()),
])

ratings = spark.read.csv(
    "data/ml-32m/ratings.csv", header=True, schema=schema
)

# TODO 2: add a column called event_time
ratings = ratings.withColumn("event_time", F.timestamp_seconds("timestamp"))
# TODO 3: add a column called year
ratings = ratings.withColumn("year", F.year("event_time"))

ratings.printSchema()
ratings.show(5)

spark.stop()