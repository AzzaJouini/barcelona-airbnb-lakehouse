# Databricks notebook source
# MAGIC %md
# MAGIC # 13 - Databricks dashboard as code
# MAGIC Creates (or updates) the AI/BI dashboard **Barcelona after tourist flats** with two pages and shared filters.

# COMMAND ----------

import json
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.dashboards import Dashboard

w = WorkspaceClient()
warehouse = next(iter(w.warehouses.list())).id
here = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get().rsplit("/", 1)[0]
NAME = "Barcelona after tourist flats"

datasets = [
    {"name": "listings", "displayName": "Listings", "queryLines": ["SELECT *, CASE WHEN ends_in_2028 THEN estimated_revenue_12m ELSE 0 END AS exposed_revenue, CASE WHEN ends_in_2028 THEN 1 ELSE 0 END AS is_hut, CASE WHEN is_long_stay THEN 1 ELSE 0 END AS long_stay FROM workspace.airbnb_gold.v_listing_details"]},
    {"name": "exposure", "displayName": "Neighbourhood exposure", "queryLines": ["SELECT * FROM workspace.airbnb_gold.kpi_neighbourhood_exposure WHERE listings > 0"]},
    {"name": "reviews", "displayName": "Monthly reviews", "queryLines": ["SELECT * FROM workspace.airbnb_gold.kpi_monthly_reviews WHERE month_start < '2026-09-01'"]},
    {"name": "importance", "displayName": "Price drivers", "queryLines": ["SELECT * FROM workspace.airbnb_gold.ml_feature_importance ORDER BY mae_increase_eur DESC LIMIT 10"]},
    {"name": "scores", "displayName": "Model scores", "queryLines": ["SELECT * FROM workspace.airbnb_gold.ml_model_scores"]},
]

counter_id = 0
def widget(kind, title, dataset, fields, encodings, pos, version=3, raw=False, description=None, **spec):
    global counter_id
    counter_id += 1
    frame = {"showTitle": True, "title": title}
    if description:
        frame.update(showDescription=True, description=description)
    return {"widget": {"name": f"w{counter_id}", "queries": [{"name": "main_query", "query": {"datasetName": dataset,
                "fields": [{"name": n, "expression": e} for n, e in fields], "disaggregated": raw}}],
                "spec": {"version": version, "widgetType": kind, "encodings": encodings, "frame": frame, **spec}},
            "position": dict(zip(("x", "y", "width", "height"), pos))}

def counter(title, dataset, expr, pos, fmt=None):
    value = {"fieldName": "value", "displayName": title}
    if fmt: value["format"] = fmt
    return widget("counter", title, dataset, [("value", expr)], {"value": value}, pos, version=2)

def bars(title, dataset, category, expr, label, pos, description=None, raw=False, colour=None):
    fields = [(category, f"`{category}`"), ("value", expr)]
    enc = {"x": {"fieldName": "value", "scale": {"type": "quantitative"}, "displayName": label},
           "y": {"fieldName": category, "scale": {"type": "categorical", "sort": {"by": "x-reversed"}}, "displayName": " "}}
    if colour:
        fields.append((colour, f"`{colour}`"))
        enc["color"] = {"fieldName": colour, "scale": {"type": "categorical"}, "displayName": " "}
    return widget("bar", title, dataset, fields, enc, pos, raw=raw, description=description)

def filter_(title, column, pos):
    global counter_id
    counter_id += 1
    q = f"filter_{column}"
    return {"widget": {"name": f"w{counter_id}", "queries": [{"name": q, "query": {"datasetName": "listings", "fields": [
                {"name": column, "expression": f"`{column}`"},
                {"name": f"{column}_associativity", "expression": "COUNT_IF(`associative_filter_predicate_group`)"}], "disaggregated": False}}],
                "spec": {"version": 2, "widgetType": "filter-multi-select", "encodings": {"fields": [{"fieldName": column, "displayName": title, "queryName": q}]},
                         "frame": {"showTitle": True, "title": title}}},
            "position": dict(zip(("x", "y", "width", "height"), pos))}

def text(lines, pos):
    global counter_id
    counter_id += 1
    return {"widget": {"name": f"w{counter_id}", "textbox_spec": lines}, "position": dict(zip(("x", "y", "width", "height"), pos))}

euro = {"type": "number-currency", "currencyCode": "EUR", "abbreviation": "compact", "decimalPlaces": {"type": "max", "places": 1}}

page1 = [
    text("# Barcelona after tourist flats\nHUT tourist flat licences end in November 2028. Source: Inside Airbnb, 17 September 2026. Revenue is an estimate.", (0, 0, 6, 2)),
    filter_("District", "district", (0, 2, 2, 1)), filter_("Room type", "room_type", (2, 2, 2, 1)), filter_("Host size", "host_segment", (4, 2, 2, 1)),
    counter("Listings", "listings", "COUNT(`listing_id`)", (0, 3, 1, 3)),
    counter("Tourist flats (HUT)", "listings", "SUM(`is_hut`)", (1, 3, 1, 3)),
    counter("Estimated revenue, 12 months", "listings", "SUM(`estimated_revenue_12m`)", (2, 3, 2, 3), euro),
    counter("Exposed revenue", "listings", "SUM(`exposed_revenue`)", (4, 3, 1, 3), euro),
    counter("HUT licences", "listings", "COUNT(DISTINCT `hut_number`)", (5, 3, 1, 3)),
    bars("Exposed revenue by district", "listings", "district", "SUM(`exposed_revenue`)", "EUR, 12 months", (0, 6, 3, 7)),
    bars("Listings by licence type", "listings", "licence_category", "COUNT(`listing_id`)", "Listings", (3, 6, 3, 7)),
    bars("Tourist flats by size of host", "listings", "host_segment", "SUM(`is_hut`)", "Tourist flats", (0, 13, 3, 6)),
    widget("scatter", "Income of residents and tourist flat density", "exposure",
           [("income_2023", "`income_2023`"), ("hut_per_1000_residents", "`hut_per_1000_residents`"), ("district", "`district`")],
           {"x": {"fieldName": "income_2023", "scale": {"type": "quantitative"}, "displayName": "Income per person 2023 (EUR)"},
            "y": {"fieldName": "hut_per_1000_residents", "scale": {"type": "quantitative"}, "displayName": "Tourist flats per 1,000 residents"},
            "color": {"fieldName": "district", "scale": {"type": "categorical"}, "displayName": "District"}}, (3, 13, 3, 6), raw=True),
]
page2 = [
    bars("What drives the price? Error increase when a variable is shuffled", "importance", "feature", "`mae_increase_eur`", "EUR", (0, 0, 3, 8), raw=True),
    bars("Model against baselines: average error, lower is better", "scores", "model", "`mae_eur`", "Mean absolute error (EUR)", (3, 0, 3, 8), raw=True),
    widget("line", "Reviews per month, by licence type", "reviews",
           [("month_start", "`month_start`"), ("value", "SUM(`reviews`)"), ("licence_category", "`licence_category`")],
           {"x": {"fieldName": "month_start", "scale": {"type": "temporal"}, "displayName": "Month"},
            "y": {"fieldName": "value", "scale": {"type": "quantitative"}, "displayName": "Reviews"},
            "color": {"fieldName": "licence_category", "scale": {"type": "categorical"}, "displayName": "Licence"}}, (0, 8, 6, 7)),
    bars("Median price per guest by district", "listings", "district", "MEDIAN(`price_per_guest`)", "EUR per guest and night", (0, 15, 3, 7)),
    bars("Listings with a minimum stay of 31 nights or more", "listings", "licence_category", "SUM(`long_stay`)", "Listings", (3, 15, 3, 7)),
]
spec = {"datasets": datasets, "pages": [
    {"name": "exposure_page", "displayName": "2028 exposure", "pageType": "PAGE_TYPE_CANVAS", "layout": page1},
    {"name": "market_page", "displayName": "Prices and demand", "pageType": "PAGE_TYPE_CANVAS", "layout": page2}]}

# COMMAND ----------

existing = [d for d in w.lakeview.list() if d.display_name == NAME]
body = Dashboard(display_name=NAME, warehouse_id=warehouse, serialized_dashboard=json.dumps(spec), parent_path=None if existing else here)
if existing:
    dashboard = w.lakeview.update(dashboard_id=existing[0].dashboard_id, dashboard=body)
else:
    dashboard = w.lakeview.create(dashboard=body)
print("dashboard ready:", f"/sql/dashboardsv3/{dashboard.dashboard_id}")
