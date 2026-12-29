# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Look before tuning
# MAGIC Reads plans and the shape of the data before anything is timed. Serverless compute has no Spark UI, so this uses `explain` and plain queries.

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
# MAGIC %md
# MAGIC ## How are rows spread over the join key?
# MAGIC One account holds about half of all transactions. The next key holds a handful.

# COMMAND ----------
from pyspark.sql import functions as F

tx = spark.table(cfg.table("transactions"))
total = tx.count()
display(
    tx.groupBy("account_id").count()
    .withColumn("share_pct", F.round(F.col("count") / total * 100, 4))
    .orderBy(F.desc("count")).limit(5)
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## What does that do to the partitions?
# MAGIC Rows per partition after a shuffle on the account, and after salting the hot account.

# COMMAND ----------
from perflab.experiments.joins import JOIN_PARTITIONS, SALT_BUCKETS

hot = F.col("account_id") == 1
salt = F.when(hot, F.pmod(F.xxhash64("txn_id"), F.lit(SALT_BUCKETS))).otherwise(F.lit(0))

def spread(label, *keys):
    sizes = tx.repartition(JOIN_PARTITIONS, *keys).groupBy(F.spark_partition_id().alias("partition")).count()
    return sizes.agg(
        F.lit(label).alias("shuffle_key"), F.count("*").alias("partitions_with_rows"),
        F.expr("median(count)").cast("bigint").alias("median_rows"), F.max("count").alias("largest_partition"),
    )

display(spread("account_id", "account_id").unionByName(spread("account_id + salt", F.col("account_id"), salt)))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Operators in every plan
# MAGIC Fewer `Exchange` and `Scan` entries mean less data moved and read. Plans come from Spark before the query runs, so AQE may still change them.

# COMMAND ----------
import json

from perflab import plans
from perflab.experiments import ALL

plan_text = {(e.name, v.name): plans.explain_text(v.build(spark, cfg)) for e in ALL for v in e.variants}
display(spark.createDataFrame(
    [(e, v, json.dumps(plans.operator_counts(text))) for (e, v), text in plan_text.items()],
    "experiment string, variant string, operators string"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## The same join, two plans
# MAGIC First with the forced sort-merge join, then with the hint removed.

# COMMAND ----------
def tree(experiment, variant):
    return "\n".join(plans.tree_lines(plan_text[experiment, variant])).strip()

print("sort_merge\n" + tree("join_strategy", "sort_merge"))
print("\nno_hint\n" + tree("join_strategy", "no_hint"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## The control
# MAGIC Spark moves this filter by itself. If both plans are the same, there is nothing to gain by moving it by hand.

# COMMAND ----------
same = plans.normalise(plan_text["filter_pushdown", "filter_after_join"]) == plans.normalise(
    plan_text["filter_pushdown", "filter_before_join"])
print("Plans are identical:", same)
