# Databricks notebook source
# MAGIC %md
# MAGIC # 08 - Silver: photos and PDF (unstructured data)
# MAGIC - **Photos** become four numbers: brightness, contrast, colourfulness and sharpness.
# MAGIC - **PDF** becomes one row of text per page, so the legal context can be searched with SQL.

# COMMAND ----------

# MAGIC %pip install pypdf pillow -q

# COMMAND ----------

import io, os
import numpy as np, pandas as pd
from PIL import Image
from pypdf import PdfReader
BRONZE, SILVER = "workspace.airbnb_bronze", "workspace.airbnb_silver"

def photo_features(content):
    img = Image.open(io.BytesIO(content)).convert("RGB")
    img.thumbnail((256, 256))
    a = np.asarray(img, dtype=float)
    grey = a.mean(axis=2)
    rg, yb = a[..., 0] - a[..., 1], (a[..., 0] + a[..., 1]) / 2 - a[..., 2]
    colour = np.hypot(rg.std(), yb.std()) + 0.3 * np.hypot(rg.mean(), yb.mean())
    laplacian = 4 * grey[1:-1, 1:-1] - grey[:-2, 1:-1] - grey[2:, 1:-1] - grey[1:-1, :-2] - grey[1:-1, 2:]
    return float(grey.mean()), float(grey.std()), float(colour), float(laplacian.var())

rows, unreadable = [], 0
for r in spark.table(f"{BRONZE}.listing_photos").select("path", "content").collect():
    try:
        rows.append((int(os.path.basename(r.path).split(".")[0]), *photo_features(bytes(r.content))))
    except Exception:
        unreadable += 1
photos = spark.createDataFrame(rows, "listing_id bigint, brightness double, contrast double, colourfulness double, sharpness double")
photos.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.photo_features")
print(f"{len(rows)} photos analysed, {unreadable} unreadable")

# COMMAND ----------

content = bytes(spark.table(f"{BRONZE}.policy_pdf").first()["content"])
pages = [(i, " ".join((p.extract_text() or "").split())) for i, p in enumerate(PdfReader(io.BytesIO(content)).pages, 1)]
(spark.createDataFrame(pages, "page int, page_text string").write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(f"{SILVER}.policy_pages"))
print(len(pages), "pages")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Where does the official document state the number of licences that will not be renewed?
# MAGIC SELECT page, substring(page_text, greatest(locate('10,101', page_text) - 200, 1), 400) AS extract
# MAGIC FROM workspace.airbnb_silver.policy_pages WHERE page_text LIKE '%10,101%' ORDER BY page
