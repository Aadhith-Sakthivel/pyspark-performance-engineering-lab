"""Join strategy and skew."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..config import LabConfig
from .base import Experiment, Variant

JOIN_PARTITIONS = 64
SALT_BUCKETS = 16


# --- Join strategy: a large fact table and a small dimension -------------------------------------


def _fees_by_category(joined: DataFrame) -> DataFrame:
    return (
        joined.groupBy("category")
        .agg(
            F.count("*").alias("transactions"),
            F.sum("amount").alias("amount"),
            F.sum(F.col("amount") * F.col("merchant_fee")).alias("fees"),
        )
        .orderBy("category")
    )


def _merchant_join(hint: str | None):
    def build(spark: SparkSession, cfg: LabConfig) -> DataFrame:
        merchants = spark.table(cfg.table("merchants"))
        if hint:
            merchants = merchants.hint(hint)
        return _fees_by_category(spark.table(cfg.table("transactions")).join(merchants, "merchant_id"))

    return build


# --- Skew: half of the fact rows share one join key ----------------------------------------------


def _fees_by_segment(joined: DataFrame) -> DataFrame:
    return (
        joined.groupBy("segment")
        .agg(
            F.count("*").alias("transactions"),
            F.sum(F.col("amount") * F.col("fee_rate")).alias("fees"),
            F.max(F.concat("description", "holder_token")).alias("last_reference"),
        )
        .orderBy("segment")
    )


def _accounts(spark: SparkSession, cfg: LabConfig) -> DataFrame:
    # The merge hint keeps the join type the same in every variant, so only skew handling differs.
    return spark.table(cfg.table("accounts")).hint("merge")


def skew_manual_repartition(spark: SparkSession, cfg: LabConfig) -> DataFrame:
    """Repartitioning on the join key looks harmless, but AQE does not split a partition it did not plan."""
    tx = spark.table(cfg.table("transactions")).repartition(JOIN_PARTITIONS, "account_id")
    return _fees_by_segment(tx.join(_accounts(spark, cfg), "account_id"))


def skew_left_to_spark(spark: SparkSession, cfg: LabConfig) -> DataFrame:
    tx = spark.table(cfg.table("transactions"))
    return _fees_by_segment(tx.join(_accounts(spark, cfg), "account_id"))


def find_hot_keys(df: DataFrame, key: str, min_share: float = 0.05) -> list:
    """Join keys that hold at least `min_share` of all rows."""
    counts = df.groupBy(key).count()
    total = df.count()
    return [r[key] for r in counts.where(F.col("count") >= F.lit(total * min_share)).orderBy(key).collect()]


def salted_join(
    facts: DataFrame, dim: DataFrame, key: str, hot_keys: list, buckets: int, row_id: str
) -> DataFrame:
    """Spread the hot keys over `buckets` partitions. Other keys are joined as usual."""
    is_hot = F.col(key).isin(hot_keys) if hot_keys else F.lit(False)
    # The salt comes from the row's own id, not rand(), so a retried task gives the same rows.
    salted_facts = facts.withColumn(
        "_salt",
        F.when(is_hot, F.pmod(F.xxhash64(row_id), F.lit(buckets)).cast("int")).otherwise(F.lit(0)),
    )
    copies = F.when(is_hot, F.sequence(F.lit(0), F.lit(buckets - 1))).otherwise(F.array(F.lit(0)))
    salted_dim = dim.withColumn("_salt", F.explode(copies)).hint("merge")
    return salted_facts.join(salted_dim, [key, "_salt"]).drop("_salt")


def skew_salted(spark: SparkSession, cfg: LabConfig) -> DataFrame:
    """The time includes finding the hot keys, because a real job has to do that too."""
    tx = spark.table(cfg.table("transactions"))
    hot = find_hot_keys(tx, "account_id")
    accounts = spark.table(cfg.table("accounts"))
    return _fees_by_segment(salted_join(tx, accounts, "account_id", hot, SALT_BUCKETS, "txn_id"))


EXPERIMENTS = (
    Experiment(
        "join_strategy",
        "Join strategy",
        "Does a small dimension need to be shuffled?",
        (
            Variant("sort_merge", "baseline", _merchant_join("merge"), "Sort-merge join forced by a hint"),
            Variant("no_hint", "optimized", _merchant_join(None), "Hint removed, Spark chooses"),
            Variant("broadcast_hint", "alternative", _merchant_join("broadcast"), "Broadcast by hint"),
        ),
    ),
    Experiment(
        "skewed_join",
        "Skewed join",
        "What happens when one key holds half of the rows?",
        (
            Variant(
                "manual_repartition",
                "baseline",
                skew_manual_repartition,
                "Repartition on the skewed key, then join",
            ),
            Variant("left_to_spark", "optimized", skew_left_to_spark, "Repartition removed"),
            Variant("salted", "alternative", skew_salted, "Hot key found, then salted"),
        ),
    ),
)
