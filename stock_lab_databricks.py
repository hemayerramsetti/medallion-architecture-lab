# Databricks notebook source
# MAGIC %md
# MAGIC # Yahoo Finance stock bars with Spark and Delta Lake
# MAGIC On Databricks Free Edition, open `00_run_pipeline`, select serverless compute, and choose
# MAGIC **Run all**. It runs these notebooks in order and passes Bronze's batch ID to Silver:
# MAGIC
# MAGIC 1. `01_bronze`: fetch daily bars from Yahoo Finance and save the raw snapshots.
# MAGIC 2. `02_silver`: validate the bars, quarantine rejects, and merge accepted bars.
# MAGIC 3. `03_gold`: build the monthly summary and the daily crossover signals from Silver.
# MAGIC
# MAGIC See `README.md` for setup and the optional storage exercise.
