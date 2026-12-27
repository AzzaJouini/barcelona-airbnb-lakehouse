# Databricks notebook source
# MAGIC %md
# MAGIC # 11 - Machine Learning: what drives the nightly price?
# MAGIC **Task:** regression, predict the nightly price of a listing.
# MAGIC
# MAGIC **Scope:** active short-stay listings (minimum stay under 31 nights) for up to 8 guests. Monthly rentals follow another market,
# MAGIC with a median price per guest almost half as high, and the few 16-guest properties are priced case by case.
# MAGIC
# MAGIC **Precautions**
# MAGIC - Estimated revenue is price x nights: using it would leak the answer, so it is excluded.
# MAGIC - One host can own many near-identical flats. Train and test sets are split **by host**, so the model is tested on hosts it has never seen.
# MAGIC - The model is compared with two simple baselines. A model that does not beat them is useless.
# MAGIC - Each price was quoted for one check-in date. The month, the weekday and the number of nights of that quote are therefore variables of the model.
# MAGIC - Prices are very skewed, so the model learns `log(1 + price)`.

# COMMAND ----------

import numpy as np, pandas as pd
from pyspark.sql import functions as F
SILVER, GOLD = "workspace.airbnb_silver", "workspace.airbnb_gold"

features = spark.sql("""
SELECT s.listing_id, s.host_id, s.price_clean AS price, s.neighbourhood, s.district, s.room_type, s.licence_category,
       s.accommodates, s.bedrooms, s.beds, s.bathrooms, s.is_shared_bathroom, s.minimum_nights, s.amenities_count,
       s.has_air_conditioning, s.has_pool, s.has_elevator, s.has_balcony, s.has_washer, s.has_workspace,
       s.description_length, s.latitude, s.longitude, s.number_of_reviews, s.reviews_last_12m, s.rating, s.rating_location,
       s.availability_365, CAST(s.is_monthly_priced AS INT) AS is_monthly_priced,
       month(s.quote_checkin) AS checkin_month, dayofweek(s.quote_checkin) AS checkin_weekday,
       datediff(s.quote_checkin, s.snapshot_date) AS days_before_checkin, s.quote_nights,
       h.listings_in_barcelona AS host_listings, CAST(h.is_superhost AS INT) AS is_superhost, h.years_as_host, n.income_2023,
       2 * 6371 * asin(sqrt(pow(sin(radians(s.latitude - 41.3870) / 2), 2)
         + cos(radians(41.3870)) * cos(radians(s.latitude)) * pow(sin(radians(s.longitude - 2.1701) / 2), 2))) AS km_to_centre
FROM workspace.airbnb_silver.listings s
JOIN workspace.airbnb_silver.hosts h ON h.host_id = s.host_id
JOIN workspace.airbnb_silver.neighbourhoods n
  ON n.neighbourhood = CASE WHEN s.neighbourhood LIKE 'el Poble Sec%' OR s.neighbourhood LIKE 'el Poble-sec%' THEN 'el Poble Sec' ELSE s.neighbourhood END
WHERE s.price_clean IS NOT NULL AND s.is_active AND NOT s.is_long_stay AND s.accommodates <= 8
""")
features.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.ml_price_features")
data = spark.table(f"{GOLD}.ml_price_features").orderBy("listing_id").toPandas()
print(data.shape, "| listings used for the model")

# COMMAND ----------

from sklearn.model_selection import GroupShuffleSplit, GroupKFold, GridSearchCV
from sklearn.compose import ColumnTransformer, TransformedTargetRegressor
from sklearn.preprocessing import OneHotEncoder, OrdinalEncoder, StandardScaler
from sklearn.impute import SimpleImputer
from sklearn.pipeline import make_pipeline
from sklearn.linear_model import Ridge
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error, median_absolute_error, r2_score
from sklearn.inspection import permutation_importance

categorical = ["neighbourhood", "district", "room_type", "licence_category"]
numeric = [c for c in data.columns if c not in categorical + ["listing_id", "host_id", "price"]]
data[numeric] = data[numeric].astype(float)
X, y, groups = data[categorical + numeric], data["price"], data["host_id"]

train, test = next(GroupShuffleSplit(n_splits=1, test_size=0.2, random_state=42).split(X, y, groups))
assert not set(groups.iloc[train]) & set(groups.iloc[test]), "a host must not be in both sets"
print(f"train {len(train):,} | test {len(test):,}")

# COMMAND ----------

log_target = lambda m: TransformedTargetRegressor(m, func=np.log1p, inverse_func=np.expm1)

ridge = log_target(make_pipeline(ColumnTransformer([
    ("cat", OneHotEncoder(handle_unknown="ignore"), categorical),
    ("num", make_pipeline(SimpleImputer(strategy="median"), StandardScaler()), numeric)]), Ridge(alpha=10)))
boosting = log_target(make_pipeline(ColumnTransformer([
    ("cat", OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1), categorical),
    ("num", "passthrough", numeric)]),
    HistGradientBoostingRegressor(learning_rate=0.05, l2_regularization=1.0, random_state=42)))

# Settings are chosen by 5-fold cross-validation, by host, on the training set only. The test set is never used to choose.
prefix = "regressor__histgradientboostingregressor__"
search = GridSearchCV(boosting, {prefix + "max_iter": [150, 400], prefix + "max_leaf_nodes": [15, 31], prefix + "min_samples_leaf": [20, 60]},
                      scoring="neg_mean_absolute_error", cv=GroupKFold(5))
search.fit(X.iloc[train], y.iloc[train], groups=groups.iloc[train])
boosting = search.best_estimator_
best_settings = {k.replace(prefix, ""): v for k, v in search.best_params_.items()}
print("best settings:", best_settings)

# Baseline: median price per guest of the same district and room type, multiplied by the number of guests
base = data.iloc[train].assign(ppg=lambda d: d.price / d.accommodates).groupby(["district", "room_type"])["ppg"].median()
overall = (data.iloc[train].price / data.iloc[train].accommodates).median()
baseline = np.array([base.get((r.district, r.room_type), overall) * r.accommodates for r in data.iloc[test].itertuples()])

def scores(name, pred):
    t = y.iloc[test]
    return {"model": name, "mae_eur": mean_absolute_error(t, pred), "median_error_eur": median_absolute_error(t, pred),
            "median_error_pct": float(np.median(np.abs(pred - t) / t) * 100), "r2": r2_score(t, pred), "r2_log": r2_score(np.log1p(t), np.log1p(pred))}

results = [scores("Baseline 1: overall median", np.full(len(test), y.iloc[train].median())),
           scores("Baseline 2: district, room type and guests", baseline)]
predictions = {}
for name, model in [("Ridge regression", ridge), ("Gradient boosting", boosting)]:
    model.fit(X.iloc[train], y.iloc[train])
    predictions[name] = model.predict(X.iloc[test])
    results.append(scores(name, predictions[name]))
results = pd.DataFrame(results).round(3)
print(results.to_string(index=False))

# COMMAND ----------

# Stability: error of the chosen model on each of the 5 cross-validation folds
cv = np.array([search.cv_results_[f"split{i}_test_score"][search.best_index_] for i in range(5)])
print("cross-validated MAE:", (-cv).round(1), "| mean", round(-cv.mean(), 1), "| std", round(cv.std(), 1))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Which variables matter?
# MAGIC Permutation importance: how much the error grows when one variable is shuffled. It shows association, **not** cause.

# COMMAND ----------

imp = permutation_importance(boosting, X.iloc[test], y.iloc[test], scoring="neg_mean_absolute_error", n_repeats=5, random_state=42)
importance = (pd.DataFrame({"feature": X.columns, "mae_increase_eur": imp.importances_mean}).sort_values("mae_increase_eur", ascending=False).round(2))
print(importance.head(15).to_string(index=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save the model run and the results

# COMMAND ----------

out = data.iloc[test][["listing_id", "price"]].assign(predicted_price=predictions["Gradient boosting"].round(2))
out["error_eur"] = (out.predicted_price - out.price).round(2)
for df_, table in [(results, "ml_model_scores"), (importance, "ml_feature_importance"), (out, "ml_price_predictions")]:
    spark.createDataFrame(df_).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.{table}")

try:
    import mlflow
    with mlflow.start_run(run_name="price_gradient_boosting"):
        mlflow.log_params({"model": "HistGradientBoosting", **best_settings, "split": "by host, 80/20"})
        mlflow.log_metrics({k: float(v) for k, v in results.iloc[-1].drop("model").items()})
        mlflow.log_metric("cv_mae_mean", float(-cv.mean()))
    print("run saved in MLflow")
except Exception as e:
    print("MLflow not available:", repr(e)[:150])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Do photos help explain the price?
# MAGIC Small experiment on the sample of photos: is a simple visual feature linked to the price per guest?

# COMMAND ----------

photos = spark.sql("""
SELECT p.brightness, p.contrast, p.colourfulness, p.sharpness, s.price_clean / s.accommodates AS price_per_guest
FROM workspace.airbnb_silver.photo_features p JOIN workspace.airbnb_silver.listings s USING (listing_id) WHERE s.price_clean IS NOT NULL""").toPandas()
corr = photos.corr(method="spearman")["price_per_guest"].drop("price_per_guest").round(3)
print(len(photos), "photos | Spearman correlation with price per guest"); print(corr.to_string())
print("With this sample size, a correlation below about", round(1.96 / np.sqrt(len(photos)), 2), "in absolute value is not distinguishable from chance.")
