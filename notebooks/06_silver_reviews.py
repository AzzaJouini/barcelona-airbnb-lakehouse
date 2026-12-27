# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Silver: guest reviews (text)
# MAGIC 0. Remove repeated reviews: the source file contains the same review id several times.
# MAGIC 1. Remove HTML tags, extra spaces, empty comments and automatic cancellation messages.
# MAGIC 2. **Privacy:** the reviewer name is dropped and the reviewer id is hashed.
# MAGIC 3. Guess the language from very frequent words.
# MAGIC 4. Compute a sentiment score for English reviews of the last 12 months, with VADER.
# MAGIC
# MAGIC VADER only understands English, so the score is not computed for other languages rather than being wrong.

# COMMAND ----------

# MAGIC %pip install vaderSentiment -q

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
BRONZE, SILVER = "workspace.airbnb_bronze", "workspace.airbnb_silver"
bronze = spark.table(f"{BRONZE}.airbnb_reviews")

text = F.trim(F.regexp_replace(F.regexp_replace("comments", "<[^>]+>", " "), r"\s+", " "))
words = lambda w: F.size(F.regexp_extract_all(F.lower("comment"), F.lit(rf"\b({w})\b"), F.lit(1)))

reviews = (bronze.select(
        F.col("id").cast("bigint").alias("review_id"),
        F.col("listing_id").cast("bigint").alias("listing_id"),
        F.to_date("date").alias("review_date"),
        F.sha2(F.concat(F.lit("dlh-project-"), F.col("reviewer_id")), 256).alias("reviewer_hash"),
        text.alias("comment"))
    .filter("comment IS NOT NULL AND length(comment) >= 3 AND review_date IS NOT NULL")
    .filter(~F.lower("comment").rlike("automated posting|the host canceled"))
    .withColumn("rank", F.row_number().over(Window.partitionBy("review_id").orderBy("listing_id"))).filter("rank = 1").drop("rank")
    .withColumn("comment_length", F.length("comment"))
    .withColumn("en", words("the|and|was|very|is|to|great|with|we"))
    .withColumn("es", words("el|la|muy|y|los|es|todo|para|con|excelente"))
    .withColumn("fr", words("le|les|et|très|est|nous|pour|bien|un"))
    .withColumn("best", F.greatest("en", "es", "fr"))
    .withColumn("language", F.when(F.col("best") == 0, "unknown").when(F.col("en") == F.col("best"), "english")
                 .when(F.col("es") == F.col("best"), "spanish").otherwise("french"))
    .drop("en", "es", "fr", "best"))
reviews.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.reviews")

n_bronze, n_silver = bronze.count(), spark.table(f"{SILVER}.reviews").count()
n_repeated = n_bronze - bronze.select("id").distinct().count()
several_listings = bronze.groupBy("id").agg(F.countDistinct("listing_id").alias("n")).filter("n > 1").count()
spark.createDataFrame([("reviews", "rows", n_bronze, n_silver),
    ("reviews", "repeated review ids", n_repeated, 0),
    ("reviews", "empty, too short or automatic comments", n_bronze - n_repeated - n_silver, 0)],
    "table_name string, check_name string, before_cleaning long, after_cleaning long") \
    .write.format("delta").mode("overwrite").saveAsTable(f"{SILVER}.quality_log_reviews")
print(f"{n_bronze:,} reviews in Bronze, {n_silver:,} in Silver | repeated ids: {n_repeated:,} | ids attached to several listings: {several_listings:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sentiment
# MAGIC The compound score goes from -1 (very negative) to +1 (very positive). A random sample of at most 60,000 reviews keeps the job light on the free edition.

# COMMAND ----------

from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
import pandas as pd

recent = (spark.table(f"{SILVER}.reviews")
    .filter("language = 'english' AND review_date >= '2025-09-18'")
    .select("review_id", "listing_id", "review_date", "comment")
    .orderBy(F.xxhash64("review_id")).limit(60000).toPandas())
analyzer = SentimentIntensityAnalyzer()
recent["sentiment_score"] = [analyzer.polarity_scores(t[:1000])["compound"] for t in recent["comment"]]
recent["sentiment"] = pd.cut(recent["sentiment_score"], [-1.01, -0.05, 0.05, 1.01], right=False,
                             labels=["negative", "neutral", "positive"]).astype(str)
(spark.createDataFrame(recent.drop(columns="comment")).write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(f"{SILVER}.review_sentiment"))
print(recent["sentiment"].value_counts(normalize=True).round(3).to_dict(), len(recent))

# COMMAND ----------

# Manual sanity check: the most negative and most positive comments must read that way
for t in list(recent.nsmallest(3, "sentiment_score")["comment"]) + list(recent.nlargest(2, "sentiment_score")["comment"]):
    print("-", t[:200])
