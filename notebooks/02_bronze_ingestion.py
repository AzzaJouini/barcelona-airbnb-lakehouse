# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Bronze: raw data in Delta tables
# MAGIC **Rule of this layer:** nothing is cleaned. CSV columns stay as text, JSON stays as JSON, images and PDF stay as bytes.
# MAGIC Two technical columns are added for traceability: the source file and the load time.

# COMMAND ----------

# MAGIC %pip install openpyxl -q

# COMMAND ----------

import pandas as pd
from pyspark.sql import functions as F

ROOT   = "/Volumes/workspace/airbnb_landing"
BRONZE = "workspace.airbnb_bronze"

def save_bronze(df, table, source):
    """Add the traceability columns and overwrite the Bronze table."""
    (df.withColumn("_source_file", F.lit(source))
       .withColumn("_ingested_at", F.current_timestamp())
       .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"{BRONZE}.{table}"))
    print(f"{table:28} {spark.table(f'{BRONZE}.{table}').count():>10,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Structured data: CSV
# MAGIC `multiLine` and `escape` are essential: descriptions and reviews contain line breaks and quotes.

# COMMAND ----------

for name in ["listings", "calendar", "reviews"]:
    file = f"{ROOT}/structured/{name}.csv.gz"
    df = (spark.read.option("header", True).option("multiLine", name != "calendar")
               .option("quote", '"').option("escape", '"').csv(file))
    save_bronze(df, f"airbnb_{name}", file)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Structured data: Excel

# COMMAND ----------

file = f"{ROOT}/structured/barcelona_neighbourhood_stats.xlsx"
income = pd.read_excel(file, sheet_name="income_per_capita").rename(
    columns={"Territory": "territory", 2021: "income_2021", 2022: "income_2022", 2023: "income_2023",
             "2021": "income_2021", "2022": "income_2022", "2023": "income_2023"})
population = pd.read_excel(file, sheet_name="population")
population.columns = ["territory", "population_2026_08"]
save_bronze(spark.createDataFrame(income),     "city_income",     file)
save_bronze(spark.createDataFrame(population), "city_population", file)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Semi-structured data: GeoJSON and JSON
# MAGIC The whole document is kept as one text value. It is parsed in Silver.

# COMMAND ----------

for name, table in [("neighbourhoods.geojson", "geo_neighbourhoods"), ("weather_daily.json", "weather_daily")]:
    file = f"{ROOT}/semi_structured/{name}"
    df = spark.read.option("wholetext", True).text(file).withColumnRenamed("value", "raw_json")
    save_bronze(df, table, file)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Unstructured data: photos and PDF

# COMMAND ----------

photos = spark.read.format("binaryFile").load(f"{ROOT}/unstructured/photos/")
save_bronze(photos, "listing_photos", f"{ROOT}/unstructured/photos/")

pdf = spark.read.format("binaryFile").load(f"{ROOT}/unstructured/tourism_measure_2024_2027.pdf")
save_bronze(pdf, "policy_pdf", f"{ROOT}/unstructured/tourism_measure_2024_2027.pdf")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.airbnb_bronze
