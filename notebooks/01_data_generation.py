# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Generate the data
# MAGIC Creates the lab's own schema and five tables. Safe to run again: the same seed gives the same rows.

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
from perflab import generator

generator.generate_all(spark, cfg)

# COMMAND ----------
display(spark.createDataFrame(generator.describe_tables(spark, cfg)).select("table", "rows", "files", "size_mb"))

# COMMAND ----------
# MAGIC %md
# MAGIC To remove everything this lab created, uncomment and run the next cell. It drops this lab's schema only.

# COMMAND ----------
# generator.drop_all(spark, cfg)
