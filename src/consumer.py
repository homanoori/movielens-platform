from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("consumer")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1")
    .getOrCreate()
)

messages = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")   # where
    .option("subscribe", "ratings")                        # which topic
    .option("startingOffsets", "earliest")                 # from the oldest
    .load()
)
messages.printSchema()

texts = messages.selectExpr("CAST(value AS STRING) AS value")

query = texts.writeStream.format("console").option("truncate", False).start()
query.awaitTermination()