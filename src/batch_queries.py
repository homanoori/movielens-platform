from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("batch-queries")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)

ratings = spark.read.parquet("data/parquet/ratings")
movies = spark.read.csv(
    "data/ml-32m/movies.csv", header=True, escape='"',
    schema="movieId INT, title STRING, genres STRING",
)

ratings.createOrReplaceTempView("ratings")
movies.createOrReplaceTempView("movies")

top_movies = spark.sql("""
    SELECT m.title,
           ROUND(AVG(r.rating), 2) AS avg_rating,
           COUNT(*) AS num_ratings
    FROM ratings r
    JOIN movies m ON r.movieId = m.movieId
    GROUP BY m.movieId, m.title
    HAVING COUNT(*) >= 1000
    ORDER BY AVG(r.rating) DESC
    LIMIT 10
""")

top_movies.show(truncate=False)

spark.stop()
