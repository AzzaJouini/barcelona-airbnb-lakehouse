# Databricks notebook source
# MAGIC %md
# MAGIC # 12 - Pipeline automation
# MAGIC Creates (or updates) one Databricks Job that runs the whole Lakehouse in the right order:
# MAGIC
# MAGIC `setup -> landing -> bronze (files, then PostgreSQL) -> six Silver notebooks in parallel -> Gold star schema -> business views + ML`
# MAGIC
# MAGIC Compared with a chain of `dbutils.notebook.run`, a Job shows each step, runs independent steps at the same time,
# MAGIC and can restart from the step that failed. The schedule is monthly because Inside Airbnb publishes snapshots, not live data.
# MAGIC It is created **paused** to save the free quota.

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

w = WorkspaceClient()
here = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get().rsplit("/", 1)[0]
JOB_NAME = "barcelona_airbnb_lakehouse"

silver = ["03_silver_listings", "04_silver_hosts", "05_silver_calendar", "06_silver_reviews", "08_silver_photos_pdf"]
steps = {
    "00_setup": [], "01_landing_download": ["00_setup"], "02_bronze_ingestion": ["01_landing_download"],
    **{s: ["02_bronze_ingestion"] for s in silver},
    "07_silver_neighbourhoods_weather": ["03_silver_listings"],
    "09_gold_star_schema": silver + ["07_silver_neighbourhoods_weather"],
    "10_gold_business_views": ["09_gold_star_schema"], "11_ml_price_model": ["09_gold_star_schema"],
}
# The PostgreSQL source is added as soon as its secret exists (see 02a_postgres_secret)
if "dlh" in [s.name for s in w.secrets.list_scopes()]:
    steps["02b_bronze_postgres"] = ["02_bronze_ingestion"]
    steps["04_silver_hosts"] = ["02b_bronze_postgres"]

tasks = [jobs.Task(task_key=name, depends_on=[jobs.TaskDependency(task_key=d) for d in deps],
                   notebook_task=jobs.NotebookTask(notebook_path=f"{here}/{name}"), max_retries=0)
         for name, deps in steps.items()]
schedule = jobs.CronSchedule(quartz_cron_expression="0 0 2 1 * ?", timezone_id="Africa/Tunis", pause_status=jobs.PauseStatus.PAUSED)

existing = [j for j in w.jobs.list(name=JOB_NAME)]
if existing:
    job_id = existing[0].job_id
    w.jobs.reset(job_id=job_id, new_settings=jobs.JobSettings(name=JOB_NAME, tasks=tasks, schedule=schedule, max_concurrent_runs=1))
else:
    job_id = w.jobs.create(name=JOB_NAME, tasks=tasks, schedule=schedule, max_concurrent_runs=1).job_id
print("job ready:", job_id, "|", len(tasks), "tasks")

# COMMAND ----------

run = w.jobs.run_now(job_id=job_id)
print("run started:", run.run_id)
