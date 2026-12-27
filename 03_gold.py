# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: monthly summary and daily crossover signals
# MAGIC Use the same catalog, schema, and prefix as Silver. This notebook rebuilds two managed Delta
# MAGIC tables from all current Silver rows: `<prefix>_gold_monthly`, with one row per source, ticker,
# MAGIC interval, and month, and `<prefix>_gold_crossovers`, with one row per crossover event.
# MAGIC It never reads quarantine. Both calculations are in `stock_rules.py`.

# COMMAND ----------
active_catalog, active_schema = spark.sql("SELECT current_catalog(), current_schema()").first()
for name, default in {
    "catalog": active_catalog,
    "schema": active_schema,
    "prefix": "stock_lab",
}.items():
    dbutils.widgets.text(name, default)

# COMMAND ----------
import json
import re

try:
    from stock_rules import daily_smas, find_crossovers, monthly_sql
except ModuleNotFoundError as exc:
    raise RuntimeError("Keep stock_rules.py next to Gold as a Python workspace file.") from exc

catalog, schema, prefix = (dbutils.widgets.get(k).strip() for k in ("catalog", "schema", "prefix"))
if not all(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", x) for x in (catalog, schema, prefix)):
    raise ValueError("Use letters, digits, underscores, or hyphens for catalog, schema, and prefix.")
if catalog.lower() in {"hive_metastore", "spark_catalog"}:
    raise ValueError("Set the catalog widget to the Unity Catalog catalog used in Silver.")

def table(suffix):
    return f"`{catalog}`.`{schema}`.`{prefix}_{suffix}`"

silver, gold, crossovers = (table(s) for s in ("silver", "gold_monthly", "gold_crossovers"))
if not spark.catalog.tableExists(silver):
    raise ValueError(f"Run Silver first with these settings: {silver}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Aggregate the available sessions
# MAGIC `close_change_pct` compares the first and last available closes in each month. It is
# MAGIC null when only one session is available. Months can be partial, and the change
# MAGIC does not include dividends.

# COMMAND ----------
spark.sql(f"CREATE OR REPLACE TABLE {gold} USING DELTA AS {monthly_sql(silver)}")

summary = spark.table(gold)
covered = summary.agg({"observed_sessions": "sum"}).first()[0] or 0
assert covered == spark.table(silver).count(), "Gold session counts do not reconcile to Silver."
print(f"Gold contains {summary.count()} monthly rows covering {covered} Silver bars.")
display(summary.orderBy("source", "symbol", "bar_month"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Find SMA crossovers
# MAGIC `sma_50` and `sma_200` average the closes of the last 50 and 200 accepted sessions, including
# MAGIC the current one. Missing dates are not filled, and a partial window has no average. A signal
# MAGIC compares each session with the previous one, so the 201st session is the first that can signal.
# MAGIC The table is replaced on each run, even when there are no events.

# COMMAND ----------
find_crossovers(daily_smas(spark.table(silver))).createOrReplaceTempView("lab_crossovers")
spark.sql(f"CREATE OR REPLACE TABLE {crossovers} USING DELTA AS SELECT * FROM lab_crossovers")

events = spark.table(crossovers)
print(f"Gold contains {events.count()} crossover events.")
display(events.orderBy("source", "symbol", "bar_interval", "bar_date"))

# COMMAND ----------
dbutils.notebook.exit(json.dumps({
    "monthly_rows": summary.count(), "sessions_covered": covered, "crossover_events": events.count(),
}))
