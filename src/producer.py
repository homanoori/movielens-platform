import json
import time

from confluent_kafka import Producer
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("producer").getOrCreate()

rows = (
    spark.read.parquet("data/parquet/ratings")
    .where("year = 2023")
    .orderBy("timestamp")       
    .select("userId", "movieId", "rating", "timestamp")
    .limit(10000)
    .collect()
)
spark.stop()

producer = Producer({"bootstrap.servers": "localhost:9092"})

for row in rows:
    message = json.dumps(row.asDict())
    producer.produce(topic="ratings", key=str(row.movieId), value=message)
    producer.poll(0)
    time.sleep(0.001)

producer.flush()
print("Sent:", len(rows))