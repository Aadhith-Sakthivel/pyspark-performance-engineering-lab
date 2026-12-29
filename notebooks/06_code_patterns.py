# Databricks notebook source
# MAGIC %md
# MAGIC # 06 Code patterns
# MAGIC Python UDFs, filter placement, repeated scans, and a control that should show no difference.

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
import time

from perflab import report, store
from perflab.experiments import BY_NAME
from perflab.harness import run_experiment

run_id = time.strftime("%Y%m%d-%H%M%S", time.gmtime())
runs = []
for name in ['python_udf', 'late_filter', 'repeated_scans', 'filter_pushdown']:
    runs += run_experiment(spark, cfg, BY_NAME[name], run_id)
store.save_runs(spark, cfg, runs)
display(spark.createDataFrame([vars(s) for s in report.summarise(runs)]).select(
    "experiment", "variant", "role", "runs", "median_s", "min_s", "max_s", "vs_baseline", "verdict"))
