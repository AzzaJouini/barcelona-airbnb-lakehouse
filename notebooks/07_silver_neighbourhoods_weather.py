# Databricks notebook source
# MAGIC %md
# MAGIC # 07 - Silver: neighbourhoods and weather (JSON and Excel)
# MAGIC The city tables and the GeoJSON do not spell every neighbourhood the same way, so names are standardised before joining.

# COMMAND ----------

from pyspark.sql import functions as F
BRONZE, SILVER = "workspace.airbnb_bronze", "workspace.airbnb_silver"

DISTRICTS = ["Barcelona", "Ciutat Vella", "Eixample", "Sants-Montjuïc", "Les Corts", "Sarrià-Sant Gervasi", "Gràcia",
             "Horta-Guinardó", "Nou Barris", "Sant Andreu (District)", "Sant Martí"]

def standardise(c):
    """Same spelling as the Airbnb files."""
    return (F.when(F.col(c).startswith("el Poble Sec") | F.col(c).startswith("el Poble-sec"), "el Poble Sec")
             .when(F.col(c).startswith("la Marina del Prat Vermell"), "la Marina del Prat Vermell")
             .otherwise(F.trim(F.regexp_replace(F.col(c), r" \(Neighborhood\)$", ""))))

# COMMAND ----------

# GeoJSON: one row per polygon, then one row per neighbourhood
schema = "features ARRAY<STRUCT<properties: STRUCT<neighbourhood: STRING, neighbourhood_group: STRING>, geometry: STRING>>"
geo = (spark.table(f"{BRONZE}.geo_neighbourhoods")
    .select(F.explode(F.from_json("raw_json", schema).features).alias("f"))
    .select(F.col("f.properties.neighbourhood").alias("neighbourhood"),
            F.col("f.properties.neighbourhood_group").alias("district"),
            F.col("f.geometry").alias("geometry_json"))
    .withColumn("neighbourhood", standardise("neighbourhood")))
print("polygons:", geo.count(), "| neighbourhoods:", geo.select("neighbourhood").distinct().count())
geo = geo.groupBy("neighbourhood").agg(F.first("district").alias("district"), F.first("geometry_json").alias("geometry_json"))

income = (spark.table(f"{BRONZE}.city_income").filter(~F.col("territory").isin(DISTRICTS))
    .select(standardise("territory").alias("neighbourhood"), "income_2021", "income_2022", "income_2023"))
population = (spark.table(f"{BRONZE}.city_population").filter(~F.col("territory").isin(DISTRICTS))
    .select(standardise("territory").alias("neighbourhood"), F.col("population_2026_08").cast("int").alias("population")))

silver = geo.join(income, "neighbourhood", "left").join(population, "neighbourhood", "left")
missing = [r.neighbourhood for r in silver.filter("income_2023 IS NULL OR population IS NULL").collect()]
print("neighbourhoods without city data:", missing)
silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.neighbourhoods")
assert not missing and silver.count() == 73, "Barcelona has 73 neighbourhoods, all must match"

# COMMAND ----------

listings = spark.table(f"{SILVER}.listings").withColumn("neighbourhood", standardise("neighbourhood"))
orphans = listings.join(spark.table(f"{SILVER}.neighbourhoods"), "neighbourhood", "left_anti").count()
print("listings without a matching neighbourhood:", orphans)
assert orphans == 0

# COMMAND ----------

# Weather JSON: parallel arrays become one row per day
w = "daily STRUCT<time: ARRAY<STRING>, temperature_2m_mean: ARRAY<DOUBLE>, precipitation_sum: ARRAY<DOUBLE>>"
weather = (spark.table(f"{BRONZE}.weather_daily").select(F.from_json("raw_json", w).daily.alias("d"))
    .select(F.explode(F.arrays_zip("d.time", "d.temperature_2m_mean", "d.precipitation_sum")).alias("x"))
    .select(F.to_date("x.time").alias("date"), F.col("x.temperature_2m_mean").alias("mean_temperature_c"),
            F.col("x.precipitation_sum").alias("precipitation_mm")).dropDuplicates(["date"]))
weather.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.weather")
print("days of weather:", spark.table(f"{SILVER}.weather").count())
