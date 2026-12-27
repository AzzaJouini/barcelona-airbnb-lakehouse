# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Landing: download the original files
# MAGIC Every source is copied unchanged into a Unity Catalog volume. A file that is already there is not downloaded again.
# MAGIC
# MAGIC | Family | File | Source |
# MAGIC |---|---|---|
# MAGIC | Structured | listings, calendar, reviews (CSV) | Inside Airbnb, snapshot of 17 September 2026, CC BY 4.0 |
# MAGIC | Structured | income and population per neighbourhood (Excel) | Barcelona Dades, City Council, CC BY 4.0, supplied with this repository |
# MAGIC | Semi-structured | neighbourhoods (GeoJSON) | Inside Airbnb |
# MAGIC | Semi-structured | daily weather (JSON) | Open-Meteo archive API |
# MAGIC | Unstructured | tourism policy report (PDF) | Barcelona City Council |

# COMMAND ----------

import os, shutil, urllib.request

ROOT = "/Volumes/workspace/airbnb_landing"
BASE = "https://data.insideairbnb.com/spain/catalonia/barcelona/2026-09-17"
WEATHER = ("https://archive-api.open-meteo.com/v1/archive?latitude=41.39&longitude=2.17"
           "&start_date=2025-09-01&end_date=2026-09-17"
           "&daily=temperature_2m_mean,precipitation_sum&timezone=Europe%2FMadrid")
PDF = ("https://ajuntament.barcelona.cat/turisme/sites/default/files/2025-12/"
       "Government%20Measure%20for%20Tourism%20Management%202024-2027_compressed.pdf")

SOURCES = [
    (f"{BASE}/data/listings.csv.gz",                  "structured/listings.csv.gz"),
    (f"{BASE}/data/calendar.csv.gz",                  "structured/calendar.csv.gz"),
    (f"{BASE}/data/reviews.csv.gz",                   "structured/reviews.csv.gz"),
    (f"{BASE}/visualisations/neighbourhoods.geojson", "semi_structured/neighbourhoods.geojson"),
    (WEATHER,                                         "semi_structured/weather_daily.json"),
    (PDF,                                             "unstructured/tourism_measure_2024_2027.pdf"),
]

def download(url, target):
    """Download one file to a temporary folder, then copy it to the volume."""
    path = f"{ROOT}/{target}"
    if os.path.exists(path) and os.path.getsize(path) > 0:
        return "already there", os.path.getsize(path)
    tmp = "/tmp/" + os.path.basename(target)
    request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(request, timeout=120) as response, open(tmp, "wb") as out:
        shutil.copyfileobj(response, out)
    shutil.copyfile(tmp, path)
    return "downloaded", os.path.getsize(path)

errors = []
for url, target in SOURCES:
    try:
        status, size = download(url, target)
        print(f"{status:14} {size/1e6:8.2f} MB  {target}")
    except Exception as e:
        errors.append(target)
        print(f"FAILED         {target}: {e!r}"[:300])

# COMMAND ----------

# The Excel workbook is stored next to the notebooks (copied from the city's public tables)
xlsx = "barcelona_neighbourhood_stats.xlsx"
shutil.copyfile(xlsx, f"{ROOT}/structured/{xlsx}")
print("copied", xlsx)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sample of listing photos
# MAGIC 400 main photos, chosen at random with a fixed seed among listings that show a price. They are used for study only and are never published.

# COMMAND ----------

import pandas as pd
from concurrent.futures import ThreadPoolExecutor

photos_dir = f"{ROOT}/unstructured/photos"
os.makedirs(photos_dir, exist_ok=True)

urls = pd.read_csv(f"{ROOT}/structured/listings.csv.gz", usecols=["id", "picture_url", "price"])
urls = urls.dropna().sample(400, random_state=42)

def get_photo(row):
    path = f"{photos_dir}/{row.id}.jpg"
    if os.path.exists(path):
        return 1
    try:
        request = urllib.request.Request(row.picture_url + "?im_w=480", headers={"User-Agent": "Mozilla/5.0"})
        data = urllib.request.urlopen(request, timeout=30).read()
        with open(path, "wb") as f:
            f.write(data)
        return 1
    except Exception:
        return 0          # a photo removed from the site is simply skipped

with ThreadPoolExecutor(8) as pool:
    ok = sum(pool.map(get_photo, urls.itertuples()))
print(f"{ok} photos available out of {len(urls)}")

# COMMAND ----------

assert not errors, f"Missing files: {errors}"
