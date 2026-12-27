# Databricks notebook source
# MAGIC %md
# MAGIC # 14 - AI/BI Genie: ask the data in plain language
# MAGIC In Lab 1, a wrong join instruction made Genie give a wrong profit. The lesson applied here: give Genie **one table where the joins
# MAGIC are already done and tested** (`v_listing_details`), and clear definitions of each measure.

# COMMAND ----------

import json
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
warehouse = next(iter(w.warehouses.list())).id
TITLE = "Chat with Barcelona Airbnb"

instructions = [
    "One row of v_listing_details is one Airbnb listing on 17 September 2026. Do not join it with other tables.",
    "A tourist flat, or HUT, is a listing where ends_in_2028 is true. Exposed revenue is SUM(estimated_revenue_12m) where ends_in_2028 is true.",
    "Exposed share is exposed revenue divided by SUM(estimated_revenue_12m) of all listings. Revenue is an estimate in EUR over 12 months.",
    "Prices are in EUR per night. Use MEDIAN, not AVG, for a typical price, because a few listings are extremely expensive.",
    "To count licences use COUNT(DISTINCT hut_number). To count listings use COUNT(*).",
    "For figures per 1,000 residents use kpi_neighbourhood_exposure, which has one row per neighbourhood."]
questions = ["What share of the estimated revenue ends in 2028?", "Which 5 neighbourhoods have the most tourist flats per 1,000 residents?",
             "How many tourist flats belong to hosts with more than 20 listings?", "What is the median price per guest in each district?"]
uid = lambda i: f"{i:032x}"
space = {"version": 2,
    "config": {"sample_questions": [{"id": uid(i + 1), "question": [q]} for i, q in enumerate(questions)]},
    "data_sources": {"tables": [{"identifier": "workspace.airbnb_gold.kpi_neighbourhood_exposure"}, {"identifier": "workspace.airbnb_gold.v_listing_details"}]},
    "instructions": {"text_instructions": [{"id": uid(100), "content": [line + "\n" for line in instructions]}]}}

existing = [s for s in (w.genie.list_spaces().spaces or []) if s.title == TITLE]
if existing:
    print("space already there:", existing[0].space_id)
else:
    s = w.genie.create_space(warehouse_id=warehouse, serialized_space=json.dumps(space), title=TITLE,
                             description="Questions about Barcelona listings and the end of tourist flat licences in 2028")
    print("space created:", s.space_id)
