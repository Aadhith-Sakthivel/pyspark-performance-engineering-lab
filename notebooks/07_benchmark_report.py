# Databricks notebook source
# MAGIC %md
# MAGIC # 07 Benchmark report
# MAGIC Reads the saved runs, summarises them and writes the files in `results/databricks`.

# COMMAND ----------
import logging
import os
import sys

root = os.path.dirname(os.getcwd())  # the notebook runs from <repo>/notebooks
sys.path.insert(0, os.path.join(root, "src"))
logging.basicConfig(level=logging.INFO, format="%(message)s")
logging.getLogger("py4j").setLevel(logging.ERROR)

from perflab.config import load_config

cfg = load_config()

# COMMAND ----------
from perflab import generator, report, store

runs = store.load_runs(spark, cfg)
summary = report.summarise(runs)
display(spark.createDataFrame([vars(s) for s in summary]).select(
    "experiment", "variant", "role", "median_s", "min_s", "max_s", "vs_baseline", "verdict"))

# COMMAND ----------
assert all(r.results_match for r in runs)
print(f"{len(runs)} timed runs, every variant returned the same result as its baseline")

# COMMAND ----------
# MAGIC %md
# MAGIC ## What the platform recorded
# MAGIC `system.query.history` has the task time of each query, if the workspace exposes it. It can lag by some minutes.
# MAGIC
# MAGIC Queries are matched to runs by start time. Runs shorter than a second cannot be matched safely, so this covers the three experiments with longer runs. The shuffle column is left out because it was zero in this workspace, while the query profile showed 1.40 GB shuffled, all read locally.

# COMMAND ----------
history = f"""
WITH matched AS (
  SELECT b.experiment, b.variant, b.repetition, b.seconds,
         SUM(q.total_task_duration_ms) / 1000 AS task_seconds
  FROM {cfg.table(store.TABLE)} b
  JOIN system.query.history q
    ON q.start_time >= CAST(b.started_at AS TIMESTAMP)
   AND q.start_time < CAST(b.started_at AS TIMESTAMP) + MAKE_DT_INTERVAL(0, 0, 0, b.seconds)
   AND q.executed_by = current_user()
  WHERE b.experiment IN ('skewed_join', 'coalesce_upstream', 'partition_count')
  GROUP BY ALL
)
SELECT experiment, variant, COUNT(*) AS runs,
       ROUND(MEDIAN(seconds), 1) AS median_s,
       ROUND(MEDIAN(task_seconds), 1) AS median_task_s,
       ROUND(MEDIAN(task_seconds) / MEDIAN(seconds), 1) AS tasks_at_once
FROM matched GROUP BY ALL ORDER BY experiment, median_s DESC
"""
try:
    display(spark.sql(history))
except Exception as error:
    print("Query history is not available here:", str(error).splitlines()[0])

# COMMAND ----------
import json
import platform

out = os.path.join(root, "results", "databricks")
os.makedirs(out, exist_ok=True)
report.write_csv(runs, os.path.join(out, "runs.csv"))
with open(os.path.join(out, "summary.md"), "w") as handle:
    handle.write(report.markdown(summary))
environment = {
    "where": "Databricks Free Edition, serverless notebook compute",
    "spark": spark.version, "python": platform.python_version(), "profile": cfg.profile,
    "warmups": cfg.warmups, "repetitions": cfg.repetitions, "tables": generator.describe_tables(spark, cfg),
}
with open(os.path.join(out, "environment.json"), "w") as handle:
    handle.write(json.dumps(environment, indent=2) + "\n")
print(report.markdown(summary))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Every timed run
# MAGIC The files above stay in the Git folder. This prints the same rows, to copy them without write access to GitHub.

# COMMAND ----------
with open(os.path.join(out, "runs.csv")) as handle:
    print(handle.read())
