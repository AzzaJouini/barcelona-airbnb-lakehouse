# Databricks notebook source
# MAGIC %md
# MAGIC # 10 - Gold: answers to the business questions
# MAGIC The figures below describe **listings visible on Airbnb on 17 September 2026**. Revenue is an estimate by Inside Airbnb:
# MAGIC nightly price multiplied by an estimate of booked nights based on reviews. It is not accounting data.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW workspace.airbnb_gold.v_listing_details AS
# MAGIC SELECT li.*, h.host_segment, h.is_superhost, n.neighbourhood, n.district, n.income_2023, n.income_group, n.population,
# MAGIC        lc.licence_category, lc.ends_in_2028, f.price, f.price_per_guest, f.guest_places, f.estimated_nights_12m,
# MAGIC        f.estimated_revenue_12m, f.availability_365, f.minimum_nights, f.number_of_reviews, f.reviews_last_12m, f.rating
# MAGIC FROM workspace.airbnb_gold.fact_listing_performance f
# MAGIC JOIN workspace.airbnb_gold.dim_listing li USING (listing_key)
# MAGIC JOIN workspace.airbnb_gold.dim_host h USING (host_key)
# MAGIC JOIN workspace.airbnb_gold.dim_neighbourhood n USING (neighbourhood_key)
# MAGIC JOIN workspace.airbnb_gold.dim_licence lc USING (licence_key)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Question 1. Which neighbourhoods depend most on tourist flats?

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.airbnb_gold.kpi_neighbourhood_exposure AS
# MAGIC SELECT n.neighbourhood_key, n.neighbourhood, n.district, n.population, n.income_2023,
# MAGIC        COUNT(v.listing_id) AS listings,
# MAGIC        COUNT_IF(v.ends_in_2028) AS hut_listings,
# MAGIC        COUNT(DISTINCT CASE WHEN v.ends_in_2028 THEN v.hut_number END) AS distinct_hut_licences,
# MAGIC        COALESCE(SUM(CASE WHEN v.ends_in_2028 THEN v.guest_places END), 0) AS hut_guest_places,
# MAGIC        ROUND(COALESCE(SUM(v.estimated_revenue_12m), 0)) AS revenue_12m,
# MAGIC        ROUND(COALESCE(SUM(CASE WHEN v.ends_in_2028 THEN v.estimated_revenue_12m END), 0)) AS hut_revenue_12m,
# MAGIC        ROUND(100 * COUNT_IF(v.ends_in_2028) / NULLIF(COUNT(v.listing_id), 0), 1) AS hut_share_pct,
# MAGIC        ROUND(1000 * COUNT_IF(v.ends_in_2028) / n.population, 2) AS hut_per_1000_residents,
# MAGIC        ROUND(100 * SUM(CASE WHEN v.ends_in_2028 THEN v.estimated_revenue_12m END) / NULLIF(SUM(v.estimated_revenue_12m), 0), 1) AS hut_revenue_share_pct
# MAGIC FROM workspace.airbnb_gold.dim_neighbourhood n
# MAGIC LEFT JOIN workspace.airbnb_gold.v_listing_details v USING (neighbourhood)
# MAGIC GROUP BY ALL

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT neighbourhood, district, hut_listings, hut_per_1000_residents, hut_share_pct, ROUND(hut_revenue_12m / 1e6, 2) AS hut_revenue_meur
# MAGIC FROM workspace.airbnb_gold.kpi_neighbourhood_exposure ORDER BY hut_per_1000_residents DESC LIMIT 12

# COMMAND ----------

# MAGIC %md
# MAGIC ## Question 2. How much estimated revenue is exposed?

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.airbnb_gold.kpi_licence_summary AS
# MAGIC SELECT licence_category, ends_in_2028, COUNT(*) AS listings, COUNT(DISTINCT hut_number) AS distinct_hut_licences,
# MAGIC        SUM(guest_places) AS guest_places, ROUND(SUM(estimated_revenue_12m)) AS revenue_12m,
# MAGIC        ROUND(100 * SUM(estimated_revenue_12m) / SUM(SUM(estimated_revenue_12m)) OVER (), 1) AS revenue_share_pct,
# MAGIC        ROUND(MEDIAN(price), 0) AS median_price, ROUND(MEDIAN(price_per_guest), 1) AS median_price_per_guest,
# MAGIC        ROUND(AVG(rating), 2) AS average_rating, ROUND(100 * AVG(CAST(is_long_stay AS INT)), 1) AS long_stay_pct
# MAGIC FROM workspace.airbnb_gold.v_listing_details GROUP BY ALL;
# MAGIC SELECT * FROM workspace.airbnb_gold.kpi_licence_summary ORDER BY revenue_12m DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Is this result solid? Sensitivity test
# MAGIC The price is one quote for one date, so expensive listings could distort the total. The exposed share is recomputed under stricter rules.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.airbnb_gold.kpi_sensitivity AS
# MAGIC SELECT * FROM (
# MAGIC   SELECT 1 AS n, 'All listings with a usable price' AS scenario, SUM(estimated_revenue_12m) AS total, SUM(CASE WHEN ends_in_2028 THEN estimated_revenue_12m END) AS exposed FROM workspace.airbnb_gold.v_listing_details
# MAGIC   UNION ALL SELECT 2, 'Without prices above 1,000 EUR', SUM(estimated_revenue_12m), SUM(CASE WHEN ends_in_2028 THEN estimated_revenue_12m END) FROM workspace.airbnb_gold.v_listing_details WHERE price <= 1000
# MAGIC   UNION ALL SELECT 3, 'Prices capped at 500 EUR', SUM(LEAST(price, 500) * estimated_nights_12m), SUM(CASE WHEN ends_in_2028 THEN LEAST(price, 500) * estimated_nights_12m END) FROM workspace.airbnb_gold.v_listing_details WHERE price IS NOT NULL
# MAGIC   UNION ALL SELECT 4, 'Only one listing per HUT licence', SUM(estimated_revenue_12m), SUM(CASE WHEN ends_in_2028 THEN estimated_revenue_12m END) FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY COALESCE(hut_number, CONCAT('x', listing_id)) ORDER BY reviews_last_12m DESC, listing_id) AS r FROM workspace.airbnb_gold.v_listing_details) WHERE r = 1
# MAGIC );
# MAGIC SELECT scenario, ROUND(total / 1e6, 1) AS total_meur, ROUND(exposed / 1e6, 1) AS exposed_meur, ROUND(100 * exposed / total, 1) AS exposed_share_pct FROM workspace.airbnb_gold.kpi_sensitivity ORDER BY n

# COMMAND ----------

# MAGIC %md
# MAGIC ## Who operates the exposed flats?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT host_segment, COUNT(*) AS hut_listings, ROUND(SUM(estimated_revenue_12m) / 1e6, 2) AS revenue_meur,
# MAGIC        ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS share_of_hut_listings_pct
# MAGIC FROM workspace.airbnb_gold.v_listing_details WHERE ends_in_2028 GROUP BY host_segment ORDER BY hut_listings DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## One licence number, several listings
# MAGIC A HUT number normally identifies one flat. A repeated number can be a duplicate advert or a typing error, so it is a signal to verify, not proof of a violation.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT CASE WHEN n = 1 THEN '1 listing' WHEN n = 2 THEN '2 listings' ELSE '3 or more' END AS listings_per_licence,
# MAGIC        COUNT(*) AS licences, SUM(n) AS listings
# MAGIC FROM (SELECT hut_number, COUNT(*) AS n FROM workspace.airbnb_gold.dim_listing WHERE hut_number IS NOT NULL GROUP BY hut_number)
# MAGIC GROUP BY 1 ORDER BY 1

# COMMAND ----------

# MAGIC %md
# MAGIC ## Demand over time and guest satisfaction

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.airbnb_gold.kpi_monthly_reviews AS
# MAGIC SELECT d.year_month, MIN(d.full_date) AS month_start, l.licence_category, COUNT(*) AS reviews,
# MAGIC        ROUND(AVG(r.sentiment_score), 3) AS average_sentiment, COUNT(r.sentiment_score) AS scored_reviews
# MAGIC FROM workspace.airbnb_gold.fact_reviews r
# MAGIC JOIN workspace.airbnb_gold.dim_date d USING (date_key)
# MAGIC JOIN workspace.airbnb_gold.dim_licence l USING (licence_key)
# MAGIC WHERE d.year >= 2019 GROUP BY d.year_month, l.licence_category;
# MAGIC SELECT licence_category, SUM(reviews) AS reviews_last_12m, SUM(scored_reviews) AS scored,
# MAGIC        ROUND(SUM(average_sentiment * scored_reviews) / SUM(scored_reviews), 3) AS average_sentiment
# MAGIC FROM workspace.airbnb_gold.kpi_monthly_reviews WHERE month_start >= '2025-10-01' GROUP BY 1 ORDER BY 2 DESC
