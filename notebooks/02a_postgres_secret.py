# Databricks notebook source
# MAGIC %md
# MAGIC # 02a - Store the PostgreSQL password safely (run once, by hand)
# MAGIC The connection string goes into a **Databricks secret**, so the password never appears in the code or on GitHub.
# MAGIC
# MAGIC 1. Open the Neon project `dlh-barcelona-airbnb`, click **Connect** and copy the connection string.
# MAGIC 2. Paste it in the box `neon_connection_string` at the top of this notebook.
# MAGIC 3. Run the last cell, then **clear the box**.

# COMMAND ----------

dbutils.widgets.text("neon_connection_string", "")

# COMMAND ----------

from databricks.sdk import WorkspaceClient
value = dbutils.widgets.get("neon_connection_string").strip()
assert value.startswith("postgres"), "Paste the connection string in the box first"
w = WorkspaceClient()
if "dlh" not in [s.name for s in w.secrets.list_scopes()]:
    w.secrets.create_scope(scope="dlh")
w.secrets.put_secret(scope="dlh", key="neon_url", string_value=value)
print("Secret saved. You can now clear the box.")
