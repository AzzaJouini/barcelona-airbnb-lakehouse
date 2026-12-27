# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Silver: listings
# MAGIC Main problems found in Bronze, and how each one is handled:
# MAGIC
# MAGIC | Problem | Treatment |
# MAGIC |---|---|
# MAGIC | every column is text | cast to the right type |
# MAGIC | price written as `$1,250.00` | remove symbols, convert to number |
# MAGIC | about 17% of prices missing | kept as NULL, never invented; `has_price` flag |
# MAGIC | extreme prices | flagged when the price per guest is above 400 EUR or below 5 EUR, then excluded from `price_clean` |
# MAGIC | `bathrooms` empty, text such as `1.5 shared baths` | number and "shared" flag extracted from the text |
# MAGIC | amenities stored as a JSON list | parsed into an array, useful ones turned into columns |
# MAGIC | licence: free text with HTML | tags removed, number extracted, classified into 5 categories |
# MAGIC | columns completely empty in this snapshot | dropped |

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

BRONZE, SILVER = "workspace.airbnb_bronze", "workspace.airbnb_silver"
bronze = spark.table(f"{BRONZE}.airbnb_listings")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Quality check before cleaning

# COMMAND ----------

n_rows = bronze.count()
n_dup  = n_rows - bronze.select("id").distinct().count()
nulls  = bronze.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in bronze.columns]).first().asDict()
empty_columns = [c for c, n in nulls.items() if n == n_rows]
print(f"rows: {n_rows:,} | duplicate ids: {n_dup} | missing prices: {nulls['price']:,} | missing licences: {nulls['license']:,}")
print(f"{len(empty_columns)} empty columns:", empty_columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Cleaning and typing

# COMMAND ----------

clean_text = lambda c: F.trim(F.regexp_replace(F.regexp_replace(F.col(c), "<[^>]+>", " "), r"\s+", " "))
amenities  = F.from_json("amenities", ArrayType(StringType()))
has        = lambda words: F.exists("amenities_list", lambda a: F.lower(a).rlike(words)).cast("int")

df = (bronze.dropDuplicates(["id"])
    .select(
        F.col("id").cast("bigint").alias("listing_id"),
        F.col("host_id").cast("bigint").alias("host_id"),
        clean_text("name").alias("listing_name"),
        F.length(clean_text("description")).alias("description_length"),
        F.trim("neighbourhood_cleansed").alias("neighbourhood"),
        F.trim("neighbourhood_group_cleansed").alias("district"),
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
        F.trim("property_type").alias("property_type"),
        F.trim("room_type").alias("room_type"),
        F.col("accommodates").cast("int").alias("accommodates"),
        F.lower(F.trim("bathrooms_text")).alias("bathrooms_text"),
        F.col("bedrooms").cast("double").cast("int").alias("bedrooms"),
        F.col("beds").cast("double").cast("int").alias("beds"),
        amenities.alias("amenities_list"),
        F.regexp_replace("price", "[$,]", "").cast("double").alias("price"),
        F.get_json_object("price_quote_raw", "$.quote.currency").alias("quote_currency"),
        F.get_json_object("price_quote_raw", "$.quote.is_monthly_priced").cast("boolean").alias("is_monthly_priced"),
        F.to_date("price_quote_checkin_date").alias("quote_checkin"),
        F.datediff(F.to_date("price_quote_checkout_date"), F.to_date("price_quote_checkin_date")).alias("quote_nights"),
        F.coalesce(F.col("minimum_nights").cast("double"),
                   F.col("minimum_nights_avg_ntm").cast("double")).alias("minimum_nights"),
        F.col("availability_365").cast("int").alias("availability_365"),
        F.col("number_of_reviews").cast("int").alias("number_of_reviews"),
        F.col("number_of_reviews_ltm").cast("int").alias("reviews_last_12m"),
        F.col("estimated_occupancy_l365d").cast("int").alias("estimated_nights_12m"),
        F.col("review_scores_rating").cast("double").alias("rating"),
        F.col("review_scores_location").cast("double").alias("rating_location"),
        F.col("review_scores_cleanliness").cast("double").alias("rating_cleanliness"),
        F.col("license").alias("licence_raw"),
        clean_text("license").alias("licence_text"),
        F.coalesce(F.col("source"), F.lit("city scrape")).alias("scrape_source"),
        F.to_date("last_scraped").alias("snapshot_date")))

# COMMAND ----------

# Bathrooms, beds and amenities
df = (df
    .withColumn("bathrooms", F.when(F.col("bathrooms_text").contains("half-bath"), 0.5)
                 .otherwise(F.expr("try_cast(regexp_extract(bathrooms_text, '([0-9.]+)', 1) AS double)")))
    .withColumn("is_shared_bathroom", F.coalesce(F.col("bathrooms_text").contains("shared"), F.lit(False)).cast("int"))
    .withColumn("beds", F.coalesce("beds", F.greatest("bedrooms", F.lit(1))))
    .withColumn("amenities_count", F.size("amenities_list"))
    .withColumn("has_air_conditioning", has(r"air conditioning|^ac\b|\bac -"))
    .withColumn("has_pool", has("pool(?! table)"))
    .withColumn("has_elevator", has("elevator"))
    .withColumn("has_balcony", has("balcony|patio|terrace"))
    .withColumn("has_washer", has(r"(^| )washer"))
    .withColumn("has_workspace", has("workspace"))
    .drop("bathrooms_text"))

# Prices: flag extremes instead of deleting the listing
df = (df
    .withColumn("has_price", F.col("price").isNotNull())
    .withColumn("price_per_guest", F.col("price") / F.col("accommodates"))
    .withColumn("is_price_outlier", F.coalesce((F.col("price_per_guest") > 400) | (F.col("price_per_guest") < 5), F.lit(False)))
    .withColumn("price_clean", F.when(~F.col("is_price_outlier"), F.col("price")))
    .withColumn("estimated_revenue_12m", F.round(F.col("price_clean") * F.col("estimated_nights_12m"), 2))
    .withColumn("is_long_stay", F.col("minimum_nights") >= 31)
    .withColumn("is_active", (F.col("availability_365") > 0) | (F.col("reviews_last_12m") > 0)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Licence classification
# MAGIC This is the key enrichment of the project. `HUTB` is the Barcelona tourist flat licence (*habitatge d'us turistic*), the one that ends in 2028.
# MAGIC
# MAGIC | Category | Rule, applied in this order |
# MAGIC |---|---|
# MAGIC | Tourist flat (HUT) | contains `HUTB` |
# MAGIC | Hotel or hostel | licence `HB` or `AJ`, or declared exempt as hotel or hostel |
# MAGIC | Seasonal rental | declared "seasonal rental", or a national number for non-tourist use (`ES..NT`) |
# MAGIC | No licence shown | empty field |
# MAGIC | Other registration | everything else |

# COMMAND ----------

text = F.upper(F.col("licence_text"))
regional = F.regexp_extract(text, r"REGIONAL REGISTRATION NUMBER\s+HUTB[\s-]*(\d{6})", 1)
anywhere = F.regexp_extract(text, r"HUTB[\s-]*(\d{6})", 1)

df = (df
    .withColumn("licence_category",
        F.when(text.isNull() | (text == ""), "No licence shown")
         .when(text.contains("HUTB"), "Tourist flat (HUT)")
         .when(text.rlike(r"NUMBER\s+(HB|AJ)[\s-]*\d") | text.rlike("EXEMPT - (HOTEL|HOSTEL)"), "Hotel or hostel")
         .when(text.contains("SEASONAL RENTAL") | text.rlike(r"ES[A-Z]{2}NT"), "Seasonal rental")
         .otherwise("Other registration"))
    .withColumn("hut_number", F.when(regional != "", regional).when(anywhere != "", anywhere))
    .withColumn("ends_in_2028", F.col("licence_category") == "Tourist flat (HUT)")
    .drop("licence_raw"))

df.groupBy("licence_category").agg(F.count("*").alias("listings"),
    F.countDistinct("hut_number").alias("distinct_hut_numbers")).orderBy(F.desc("listings")).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Save, then check after cleaning

# COMMAND ----------

(df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.listings"))
silver = spark.table(f"{SILVER}.listings")

checks = [
    ("listings", "rows",                              n_rows,             silver.count()),
    ("listings", "duplicate ids",                     n_dup,              silver.count() - silver.select("listing_id").distinct().count()),
    ("listings", "missing prices (kept as NULL)",     nulls["price"],     silver.filter(~F.col("has_price")).count()),
    ("listings", "extreme prices excluded",           silver.filter("is_price_outlier").count(), 0),
    ("listings", "missing beds",                      nulls["beds"],      silver.filter("beds IS NULL").count()),
    ("listings", "empty columns",                     len(empty_columns), 0),
    ("listings", "listings without neighbourhood",    nulls["neighbourhood_cleansed"], silver.filter("neighbourhood IS NULL").count()),
]
log = spark.createDataFrame(checks, "table_name string, check_name string, before_cleaning long, after_cleaning long")
log.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.quality_log_listings")
log.show(truncate=False)
assert silver.count() == silver.select("listing_id").distinct().count(), "listing_id must be unique"
