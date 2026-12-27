# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Silver: hosts
# MAGIC Host details come from the PostgreSQL source when it is connected (`02b`). Otherwise they are rebuilt from the listings file, where they are repeated on every row.
# MAGIC The result is **one row per host**.
# MAGIC **Privacy:** the host name is not kept. Only the numeric id and professional attributes remain.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE, SILVER = "workspace.airbnb_bronze", "workspace.airbnb_silver"
bronze = spark.table(f"{BRONZE}.airbnb_listings")

# Number of listings really present in the file: more reliable than the figure declared on the site
per_host = bronze.groupBy(F.col("host_id").cast("bigint").alias("host_id")).agg(F.countDistinct("id").alias("listings_in_barcelona"))

if spark.catalog.tableExists(f"{BRONZE}.postgres_hosts"):
    source = spark.table(f"{BRONZE}.postgres_hosts").withColumn("rank", F.lit(1))
    print("source: PostgreSQL")
else:
    latest = Window.partitionBy("host_id").orderBy(F.desc("last_scraped"), F.desc(F.col("id").cast("bigint")))
    source = bronze.withColumn("rank", F.row_number().over(latest)).withColumnRenamed("hosts_time_as_host_years", "years_as_host")
    print("source: listings file")

hosts = (source.filter("rank = 1").select(
        F.col("host_id").cast("bigint").alias("host_id"),
        (F.col("host_is_superhost") == "t").alias("is_superhost"),
        (F.col("host_identity_verified") == "t").alias("is_identity_verified"),
        F.col("years_as_host").cast("double").cast("int").alias("years_as_host"),
        F.trim("host_location").alias("host_location"))
    .join(per_host, "host_id")
    .withColumn("is_based_in_barcelona", F.coalesce(F.col("host_location").contains("Barcelona"), F.lit(False)))
    .withColumn("host_segment",
        F.when(F.col("listings_in_barcelona") == 1, "1 listing")
         .when(F.col("listings_in_barcelona") <= 5, "2 to 5 listings")
         .when(F.col("listings_in_barcelona") <= 20, "6 to 20 listings")
         .otherwise("More than 20 listings"))
    .drop("host_location"))

hosts.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.hosts")

# COMMAND ----------

silver = spark.table(f"{SILVER}.hosts")
assert silver.count() == bronze.select("host_id").distinct().count(), "one row per host expected"
silver.groupBy("host_segment").agg(F.count("*").alias("hosts"), F.sum("listings_in_barcelona").alias("listings")).orderBy("hosts").show(truncate=False)
