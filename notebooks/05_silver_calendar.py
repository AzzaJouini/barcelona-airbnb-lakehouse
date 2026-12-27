# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Silver: calendar
# MAGIC One row per listing and per night for the next 12 months. The 2026 files contain **no nightly price**, so this table measures availability only.
# MAGIC A night that is not available may be booked *or* blocked by the host: the file cannot tell them apart.

# COMMAND ----------

from pyspark.sql import functions as F
BRONZE, SILVER = "workspace.airbnb_bronze", "workspace.airbnb_silver"
bronze = spark.table(f"{BRONZE}.airbnb_calendar")

calendar = (bronze.select(
        F.col("listing_id").cast("bigint").alias("listing_id"),
        F.to_date("date").alias("night"),
        (F.col("available") == "t").alias("is_available"),
        F.col("minimum_nights").cast("double").cast("int").alias("minimum_nights"))
    .dropDuplicates(["listing_id", "night"])
    .filter("listing_id IS NOT NULL AND night IS NOT NULL"))
calendar.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.calendar")

# COMMAND ----------

silver = spark.table(f"{SILVER}.calendar")
n_bronze, n_silver = bronze.count(), silver.count()
log = spark.createDataFrame([("calendar", "rows", n_bronze, n_silver),
    ("calendar", "duplicate or invalid nights", n_bronze - n_silver, 0)],
    "table_name string, check_name string, before_cleaning long, after_cleaning long")
log.write.format("delta").mode("overwrite").saveAsTable(f"{SILVER}.quality_log_calendar")
log.show(truncate=False)
silver.agg(F.min("night"), F.max("night"), F.countDistinct("listing_id")).show()
