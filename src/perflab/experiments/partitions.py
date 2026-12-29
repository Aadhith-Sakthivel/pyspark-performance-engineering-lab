"""Partition counts, repartition against coalesce, and file sizes."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..config import LabConfig
from .base import Experiment, Variant

TOO_MANY = 2000
MODERATE = 32


def _merchant_days(tx: DataFrame) -> DataFrame:
    daily = tx.groupBy("merchant_id", "txn_date").agg(
        F.count("*").alias("transactions"), F.sum("amount").alias("amount")
    )
    return daily.agg(
        F.count("*").alias("merchant_days"),
        F.sum("transactions").alias("transactions"),
        F.sum("amount").alias("amount"),
        F.max("amount").alias("largest_day"),
    )


def _aggregate_after(partitions: int | None):
    def build(spark: SparkSession, cfg: LabConfig) -> DataFrame:
        tx = spark.table(cfg.table("transactions"))
        if partitions:
            tx = tx.repartition(partitions, "merchant_id", "txn_date")
        return _merchant_days(tx)

    return build


def _digests(spark: SparkSession, cfg: LabConfig) -> DataFrame:
    """Row-level work that is worth doing in parallel."""
    digest = F.sha2(F.sha2(F.concat_ws("|", "txn_id", "description", "amount"), 512), 512)
    return spark.table(cfg.table("transactions")).select("amount", F.substring(digest, 1, 8).alias("digest"))


def _single_output(how: str):
    def build(spark: SparkSession, cfg: LabConfig) -> DataFrame:
        rows = _digests(spark, cfg)
        if how == "coalesce":
            rows = rows.coalesce(1)
        elif how == "repartition":
            rows = rows.repartition(1)
        return rows.agg(
            F.count("*").alias("transactions"),
            F.sum("amount").alias("amount"),
            F.min("digest").alias("first_digest"),
            F.max("digest").alias("last_digest"),
        )

    return build


def _country_totals(table: str):
    def build(spark: SparkSession, cfg: LabConfig) -> DataFrame:
        return (
            spark.table(cfg.table(table))
            .groupBy("country")
            .agg(F.count("*").alias("transactions"), F.sum("amount").alias("amount"))
            .orderBy("country")
        )

    return build


EXPERIMENTS = (
    Experiment(
        "partition_count",
        "Partition count",
        "Does repartitioning before an aggregation help?",
        (
            Variant(
                "repartition_2000",
                "baseline",
                _aggregate_after(TOO_MANY),
                f"{TOO_MANY:,} partitions set by hand",
            ),
            Variant(
                "repartition_32",
                "alternative",
                _aggregate_after(MODERATE),
                f"{MODERATE} partitions set by hand",
            ),
            Variant("no_repartition", "optimized", _aggregate_after(None), "Repartition removed"),
        ),
    ),
    Experiment(
        "coalesce_upstream",
        "Coalesce or repartition",
        "What does coalesce(1) do to the work before it?",
        (
            Variant("coalesce_1", "baseline", _single_output("coalesce"), "coalesce(1) after heavy work"),
            Variant("repartition_1", "optimized", _single_output("repartition"), "repartition(1) instead"),
            Variant("neither", "alternative", _single_output("none"), "No single partition needed"),
        ),
    ),
    Experiment(
        "small_files",
        "Small files",
        "What do thousands of small files cost?",
        (
            Variant(
                "small_files", "baseline", _country_totals("transactions_small_files"), "Many small files"
            ),
            Variant(
                "compacted",
                "optimized",
                _country_totals("transactions_compacted"),
                "Same rows after OPTIMIZE",
            ),
        ),
    ),
)
