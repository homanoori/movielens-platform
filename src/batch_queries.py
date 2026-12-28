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

movie_genres = spark.sql("""
    SELECT movieId, explode(split(genres, '[|]')) AS genre
    FROM movies
""")
movie_genres.createOrReplaceTempView("movie_genres")

genre_counts = spark.sql("""
    SELECT r.year, g.genre, COUNT(*) AS num_ratings 
    FROM ratings r
    JOIN movie_genres g ON r.movieId = g.movieId
    GROUP BY g.genre, r.year
    ORDER BY num_ratings DESC
""")
genre_counts.createOrReplaceTempView("genre_counts")

top_genres = spark.sql("""
    SELECT year, 
        MAX_BY(genre, num_ratings) AS top_genre,
        MAX(num_ratings) AS num_ratings
    FROM genre_counts
    GROUP BY year
    ORDER BY year DESC
""")

top_movies.show(truncate=False)
top_genres.show(50)

top_movies.coalesce(1).write.mode("overwrite").parquet("data/results/top_movies")
top_genres.coalesce(1).write.mode("overwrite").parquet("data/results/top_genres")





spark.stop()
