# Databricks notebook source
# MAGIC %md
# MAGIC # 09 - Gold: star schema
# MAGIC Three fact tables share the same dimensions (a *constellation*, seen in chapter 1).
# MAGIC
# MAGIC | Table | Grain: one row is... |
# MAGIC |---|---|
# MAGIC | `fact_listing_performance` | one listing at the snapshot date |
# MAGIC | `fact_availability` | one listing and one calendar month |
# MAGIC | `fact_reviews` | one guest review |
# MAGIC
# MAGIC Dimensions: `dim_date`, `dim_neighbourhood`, `dim_host`, `dim_licence`, `dim_listing`.

# COMMAND ----------

from pyspark.sql import functions as F
SILVER, GOLD = "workspace.airbnb_silver", "workspace.airbnb_gold"

def save_gold(query, table):
    (spark.sql(query).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.{table}"))
    print(f"{table:28} {spark.table(f'{GOLD}.{table}').count():>10,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimensions
# MAGIC Every dimension gets a surrogate key with `ROW_NUMBER()`.

# COMMAND ----------

save_gold("""
SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key, d AS full_date,
       day(d) AS day, month(d) AS month, date_format(d, 'MMMM') AS month_name,
       quarter(d) AS quarter, year(d) AS year, date_format(d, 'yyyy-MM') AS year_month,
       date_format(d, 'EEEE') AS day_name, dayofweek(d) IN (1, 7) AS is_weekend,
       w.mean_temperature_c, w.precipitation_mm
FROM (SELECT explode(sequence(DATE'2010-01-01', DATE'2027-12-31', INTERVAL 1 DAY)) AS d)
LEFT JOIN workspace.airbnb_silver.weather w ON w.date = d
""", "dim_date")

save_gold("""
SELECT ROW_NUMBER() OVER (ORDER BY district, neighbourhood) AS neighbourhood_key,
       neighbourhood, district, population, income_2023,
       CASE NTILE(3) OVER (ORDER BY income_2023) WHEN 1 THEN 'Lower income' WHEN 2 THEN 'Middle income' ELSE 'Higher income' END AS income_group
FROM workspace.airbnb_silver.neighbourhoods
""", "dim_neighbourhood")

save_gold("""
SELECT ROW_NUMBER() OVER (ORDER BY host_id) AS host_key, host_id, host_segment, listings_in_barcelona,
       is_superhost, is_identity_verified, years_as_host, is_based_in_barcelona
FROM workspace.airbnb_silver.hosts
""", "dim_host")

save_gold("""
SELECT ROW_NUMBER() OVER (ORDER BY licence_category) AS licence_key, licence_category, ends_in_2028
FROM (SELECT DISTINCT licence_category, ends_in_2028 FROM workspace.airbnb_silver.listings)
""", "dim_licence")

save_gold("""
SELECT ROW_NUMBER() OVER (ORDER BY listing_id) AS listing_key, listing_id, listing_name, property_type, room_type,
       accommodates, bedrooms, beds, bathrooms, is_long_stay, is_active, hut_number, latitude, longitude
FROM workspace.airbnb_silver.listings
""", "dim_listing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Facts

# COMMAND ----------

save_gold("""
SELECT li.listing_key, h.host_key, n.neighbourhood_key, lc.licence_key,
       CAST(date_format(s.snapshot_date, 'yyyyMMdd') AS INT) AS date_key,
       s.price_clean AS price, s.price_clean / s.accommodates AS price_per_guest, s.accommodates AS guest_places,
       s.estimated_nights_12m, s.estimated_revenue_12m, s.availability_365, s.minimum_nights,
       s.number_of_reviews, s.reviews_last_12m, s.rating
FROM workspace.airbnb_silver.listings s
JOIN workspace.airbnb_gold.dim_listing li       ON li.listing_id = s.listing_id
JOIN workspace.airbnb_gold.dim_host h           ON h.host_id = s.host_id
JOIN workspace.airbnb_gold.dim_neighbourhood n  ON n.neighbourhood = CASE WHEN s.neighbourhood LIKE 'el Poble Sec%' OR s.neighbourhood LIKE 'el Poble-sec%' THEN 'el Poble Sec' ELSE s.neighbourhood END
JOIN workspace.airbnb_gold.dim_licence lc       ON lc.licence_category = s.licence_category
""", "fact_listing_performance")

save_gold("""
SELECT f.listing_key, f.host_key, f.neighbourhood_key, f.licence_key,
       CAST(date_format(trunc(c.night, 'MM'), 'yyyyMMdd') AS INT) AS date_key,
       COUNT(*) AS nights_in_calendar,
       SUM(CASE WHEN c.is_available THEN 1 ELSE 0 END) AS nights_available,
       SUM(CASE WHEN c.is_available THEN 0 ELSE 1 END) AS nights_unavailable
FROM workspace.airbnb_silver.calendar c
JOIN workspace.airbnb_gold.dim_listing li ON li.listing_id = c.listing_id
JOIN workspace.airbnb_gold.fact_listing_performance f ON f.listing_key = li.listing_key
GROUP BY ALL
""", "fact_availability")

save_gold("""
SELECT r.review_id, f.listing_key, f.host_key, f.neighbourhood_key, f.licence_key,
       CAST(date_format(r.review_date, 'yyyyMMdd') AS INT) AS date_key,
       r.language, r.comment_length, s.sentiment_score, s.sentiment
FROM workspace.airbnb_silver.reviews r
JOIN workspace.airbnb_gold.dim_listing li ON li.listing_id = r.listing_id
JOIN workspace.airbnb_gold.fact_listing_performance f ON f.listing_key = li.listing_key
LEFT JOIN workspace.airbnb_silver.review_sentiment s ON s.review_id = r.review_id
""", "fact_reviews")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Integrity tests
# MAGIC A join on a key that is not unique silently **multiplies** the rows. These tests stop the pipeline if that happens.

# COMMAND ----------

n = lambda t: spark.table(t).count()
tests = {
    "listings: Silver = fact":      n(f"{SILVER}.listings") == n(f"{GOLD}.fact_listing_performance"),
    "reviews: Silver = fact":       n(f"{SILVER}.reviews") == n(f"{GOLD}.fact_reviews"),
    "calendar nights: Silver = fact": n(f"{SILVER}.calendar") == spark.table(f"{GOLD}.fact_availability").agg(F.sum("nights_in_calendar")).first()[0],
    "revenue: Silver = fact":       abs(spark.table(f"{SILVER}.listings").agg(F.sum("estimated_revenue_12m")).first()[0]
                                        - spark.table(f"{GOLD}.fact_listing_performance").agg(F.sum("estimated_revenue_12m")).first()[0]) < 1,
}
for dim, key in [("dim_date", "date_key"), ("dim_neighbourhood", "neighbourhood_key"), ("dim_host", "host_key"), ("dim_licence", "licence_key"), ("dim_listing", "listing_key")]:
    d = spark.table(f"{GOLD}.{dim}")
    tests[f"{dim}: unique key"] = d.count() == d.select(key).distinct().count()
    for fact in ["fact_listing_performance", "fact_availability", "fact_reviews"]:
        f = spark.table(f"{GOLD}.{fact}")
        if key in f.columns:
            tests[f"{fact} -> {dim}: no orphan"] = f.join(d, key, "left_anti").count() == 0
for name, ok in tests.items():
    print("PASS" if ok else "FAIL", "|", name)
assert all(tests.values()), "Integrity test failed"
