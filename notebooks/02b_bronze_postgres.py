# Databricks notebook source
# MAGIC %md
# MAGIC # 02b - Relational source: hosts in PostgreSQL (Neon)
# MAGIC In a real company, hosts would live in an operational database (OLTP), not in a CSV file. To reproduce this situation:
# MAGIC 1. host attributes are normalised out of the listings file (one row per host, **without names**) and loaded once into PostgreSQL;
# MAGIC 2. the Bronze layer then reads them **from PostgreSQL**, like any other source system.
# MAGIC
# MAGIC The data is real (Inside Airbnb). Only its location in a database is simulated.

# COMMAND ----------

# MAGIC %pip install pg8000 -q

# COMMAND ----------

import json
from urllib.parse import urlparse, unquote
import pg8000.native
from pyspark.sql import functions as F
from pyspark.sql.window import Window

URL = dbutils.secrets.get("dlh", "neon_url")      # shown as [REDACTED] if printed
BRONZE = "workspace.airbnb_bronze"

def connect():
    u = urlparse(URL)
    return pg8000.native.Connection(user=unquote(u.username), password=unquote(u.password), host=u.hostname,
                                    port=u.port or 5432, database=u.path.lstrip("/"), ssl_context=True)

latest = Window.partitionBy("host_id").orderBy(F.desc("last_scraped"), F.desc(F.col("id").cast("bigint")))
hosts = (spark.table(f"{BRONZE}.airbnb_listings")
    .withColumn("r", F.row_number().over(latest)).filter("r = 1")
    .select(F.col("host_id").cast("bigint"), "host_is_superhost", "host_identity_verified",
            F.col("hosts_time_as_host_years").alias("years_as_host"), "host_location").collect())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Operational side: create and fill the table

# COMMAND ----------

COLUMNS = "host_id BIGINT, host_is_superhost TEXT, host_identity_verified TEXT, years_as_host TEXT, host_location TEXT"

conn = connect()
conn.run("CREATE SCHEMA IF NOT EXISTS crm")
conn.run("CREATE TABLE IF NOT EXISTS crm.hosts (host_id BIGINT PRIMARY KEY, host_is_superhost TEXT, "
         "host_identity_verified TEXT, years_as_host TEXT, host_location TEXT)")
for start in range(0, len(hosts), 1000):          # 1,000 hosts per statement
    batch = json.dumps([r.asDict() for r in hosts[start:start + 1000]])
    conn.run(f"""INSERT INTO crm.hosts SELECT * FROM json_to_recordset(CAST(:batch AS json)) AS t({COLUMNS})
        ON CONFLICT (host_id) DO UPDATE SET host_is_superhost = EXCLUDED.host_is_superhost,
            host_identity_verified = EXCLUDED.host_identity_verified, years_as_host = EXCLUDED.years_as_host,
            host_location = EXCLUDED.host_location""", batch=batch)
conn.close()
print("hosts sent to PostgreSQL:", len(hosts))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Lakehouse side: ingest the PostgreSQL table into Bronze

# COMMAND ----------

conn = connect()
rows = [tuple(r) for r in conn.run("SELECT host_id, host_is_superhost, host_identity_verified, years_as_host, host_location FROM crm.hosts")]
conn.close()
schema = "host_id bigint, host_is_superhost string, host_identity_verified string, years_as_host string, host_location string"
(spark.createDataFrame(rows, schema)
    .withColumn("_source_file", F.lit("postgresql: crm.hosts")).withColumn("_ingested_at", F.current_timestamp())
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{BRONZE}.postgres_hosts"))
assert spark.table(f"{BRONZE}.postgres_hosts").count() == len(hosts)
spark.table(f"{BRONZE}.postgres_hosts").show(5)
