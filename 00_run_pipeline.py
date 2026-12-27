# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Run the stock pipeline
# MAGIC Attach **Serverless** compute, check the widgets, and choose **Run all**. This driver runs
# MAGIC Bronze, Silver, and Gold in order with one catalog, schema, and prefix, and passes the
# MAGIC `batch_id` returned by Bronze to Silver. If a stage fails, the driver fails and later stages don't run.
# MAGIC
# MAGIC With `run_checks` set to `yes`, it then runs `04_verify`, which replays the batch, runs the
# MAGIC inline checks, and writes `evidence.md` next to this notebook.

# COMMAND ----------

active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
for name, default in {
    "catalog": active_catalog,
    "schema": active_schema,
    "prefix": "stock_hw1",
    "symbols": "AAPL,MSFT,NVDA",
    "start": "2024-01-02",
    "end": "2026-01-01",
}.items():
    dbutils.widgets.text(name, default)
dbutils.widgets.dropdown("run_checks", "yes", ["yes", "no"])

# COMMAND ----------

import json

TIMEOUT_SECONDS = 3600
target = {name: dbutils.widgets.get(name).strip() for name in ("catalog", "schema", "prefix")}
request = {name: dbutils.widgets.get(name).strip() for name in ("symbols", "start", "end")}
silver_options = {"inject_bad_bar": "no", "run_storage_lab": "no"}


def run_stage(notebook, arguments):
    # notebook.run raises if the child notebook fails, which stops this cell and the driver.
    print(f"Running {notebook} with {arguments}")
    result = json.loads(dbutils.notebook.run(f"./{notebook}", TIMEOUT_SECONDS, arguments))
    print(f"{notebook} returned {result}")
    return result


bronze_result = run_stage("01_bronze", {**target, **request})
batch_id = bronze_result["batch_id"]
silver_result = run_stage("02_silver", {**target, **silver_options, "batch_id": batch_id})
if silver_result["batch_id"] != batch_id:
    raise RuntimeError("Silver processed a different batch from the one Bronze wrote.")
gold_result = run_stage("03_gold", target)

# COMMAND ----------

if dbutils.widgets.get("run_checks") == "yes":
    stage_results = {"01_bronze": bronze_result, "02_silver": silver_result, "03_gold": gold_result}
    evidence = dbutils.notebook.run("./04_verify", TIMEOUT_SECONDS, {
        **target, "batch_id": batch_id, "stage_results": json.dumps(stage_results),
    })
    print(evidence)
