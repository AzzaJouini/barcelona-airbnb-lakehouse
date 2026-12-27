# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Project setup
# MAGIC **Barcelona without tourist flats: a Data Lakehouse on Airbnb data**
# MAGIC
# MAGIC Barcelona will not renew its tourist flat licences after November 2028. This project asks:
# MAGIC 1. Which neighbourhoods depend most on short-term rentals?
# MAGIC 2. How much estimated host revenue is exposed?
# MAGIC 3. What drives the nightly price today?
# MAGIC
# MAGIC This notebook creates one schema per Medallion layer, and one volume per family of data.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.airbnb_landing COMMENT 'Original files, exactly as received';
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.airbnb_bronze  COMMENT 'Raw data stored as Delta tables, no transformation';
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.airbnb_silver  COMMENT 'Cleaned, typed, deduplicated and enriched data';
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.airbnb_gold    COMMENT 'Star schema for BI and feature table for ML';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.airbnb_landing.structured      COMMENT 'CSV and Excel';
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.airbnb_landing.semi_structured COMMENT 'GeoJSON and JSON';
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.airbnb_landing.unstructured    COMMENT 'Images and PDF';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN workspace LIKE 'airbnb*'
