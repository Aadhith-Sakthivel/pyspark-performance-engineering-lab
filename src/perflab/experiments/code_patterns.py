"""Python UDFs, filter placement and repeated scans."""

from __future__ import annotations

from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ..config import LabConfig
from ..generator import DAYS, START_DATE
from .base import Experiment, Variant

MONTH = ("2026-06-01", "2026-07-01")


# --- Python UDF against built-in functions --------------------------------------------------------
# All three versions take whole cents. An Arrow UDF given the decimal column straight from a Parquet scan
# hung on local Spark 4.2.0 during development, and integers are exact as well.


def make_risk_band():
    """The business rule in plain Python. The other two versions must match it.

    It is built inside a function so that Spark sends the code itself to the workers. A function at the top
    of this file would be sent by name, and workers that cannot import `perflab` would fail.
    """

    def risk_band(cents, country, channel):
        if cents is None:
            return "UNKNOWN"
        if cents >= 400_000 and country not in ("SG", "AE"):
            return "HIGH"
        if channel == "ONLINE" and cents >= 100_000:
            return "MEDIUM"
        return "LOW"

    return risk_band


def python_risk_band(cents, country, channel):
    return F.udf(make_risk_band(), "string")(cents, country, channel)


def pandas_risk_band(cents, country, channel):
    @F.pandas_udf("string")
    def band(cents, country, channel):
        import pandas as pd

        out = pd.Series("LOW", index=cents.index, dtype=object)
        out[(channel == "ONLINE") & (cents >= 100_000)] = "MEDIUM"
        out[(cents >= 400_000) & ~country.isin(["SG", "AE"])] = "HIGH"
        out[cents.isna()] = "UNKNOWN"
        return out

    return band(cents, country, channel)


def native_risk_band(cents, country, channel):
    return (
        F.when(cents.isNull(), "UNKNOWN")
        .when((cents >= 400_000) & ~country.isin("SG", "AE"), "HIGH")
        .when((channel == "ONLINE") & (cents >= 100_000), "MEDIUM")
        .otherwise("LOW")
    )


def _by_risk_band(rule):
    def build(spark: SparkSession, cfg: LabConfig) -> DataFrame:
        cents = (F.col("amount") * 100).cast("bigint")
        return (
            spark.table(cfg.table("transactions"))
            .select("amount", rule(cents, F.col("country"), F.col("channel")).alias("risk_band"))
            .groupBy("risk_band")
            .agg(F.count("*").alias("transactions"), F.sum("amount").alias("amount"))
            .orderBy("risk_band")
        )

    return build


# --- Filter placement -----------------------------------------------------------------------------


def _in_month(df: DataFrame) -> DataFrame:
    return df.where((F.col("txn_date") >= F.lit(MONTH[0])) & (F.col("txn_date") < F.lit(MONTH[1])))


def _month_summary(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("txn_type")
        .agg(
            F.count("*").alias("transactions"),
            F.sum("amount").alias("amount"),
            F.max("description").alias("last_reference"),
        )
        .orderBy("txn_type")
    )


def late_filter(spark: SparkSession, cfg: LabConfig) -> DataFrame:
    """Remove duplicates from the whole year, then keep one month."""
    return _month_summary(_in_month(spark.table(cfg.table("transactions")).dropDuplicates(["txn_id"])))


def early_filter(spark: SparkSession, cfg: LabConfig) -> DataFrame:
    """Same result, because both copies of a transaction carry the same date.

    Spark cannot make this change itself. It does not know that txn_id determines txn_date.
    """
    tx = _in_month(spark.table(cfg.table("transactions")))
    needed = tx.select("txn_id", "txn_type", "amount", "description")
    return _month_summary(needed.dropDuplicates(["txn_id"]))


def filter_after_join(spark: SparkSession, cfg: LabConfig) -> DataFrame:
    joined = spark.table(cfg.table("transactions")).join(spark.table(cfg.table("merchants")), "merchant_id")
    return _category_totals(_in_month(joined))


def filter_before_join(spark: SparkSession, cfg: LabConfig) -> DataFrame:
    tx = _in_month(spark.table(cfg.table("transactions")))
    return _category_totals(tx.join(spark.table(cfg.table("merchants")), "merchant_id"))


def _category_totals(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("category")
        .agg(F.count("*").alias("transactions"), F.sum("amount").alias("amount"))
        .orderBy("category")
    )


# --- One scan per metric against one scan ---------------------------------------------------------


def _merchant_checksum(per_merchant: DataFrame) -> DataFrame:
    """Reduce one row per merchant to a single row that changes if any merchant changes."""
    metrics = ["transactions", "amount", "refunds", "online_amount", "active_days"]
    row_hash = F.xxhash64("merchant_id", *metrics).cast("decimal(38,0)")
    return per_merchant.agg(
        F.count("*").alias("merchants"),
        *[F.sum(m).alias(m) for m in metrics],
        F.sum(row_hash).alias("checksum"),
    )


def repeated_scans(spark: SparkSession, cfg: LabConfig) -> DataFrame:
    """One query per metric, joined at the end. Common when metrics are added one at a time."""
    tx = spark.table(cfg.table("transactions"))
    parts = [
        tx.groupBy("merchant_id").agg(F.count("*").alias("transactions")),
        tx.groupBy("merchant_id").agg(F.sum("amount").alias("amount")),
        tx.where(F.col("txn_type") == "REFUND").groupBy("merchant_id").agg(F.count("*").alias("refunds")),
        tx.where(F.col("channel") == "ONLINE")
        .groupBy("merchant_id")
        .agg(F.sum("amount").alias("online_amount")),
        tx.groupBy("merchant_id").agg(F.countDistinct("txn_date").alias("active_days")),
    ]
    joined = reduce(lambda left, right: left.join(right, "merchant_id", "left"), parts)
    return _merchant_checksum(
        joined.fillna(0, ["refunds"]).withColumn("online_amount", _zero("online_amount"))
    )


def single_scan(spark: SparkSession, cfg: LabConfig) -> DataFrame:
    """One pass over the table. The distinct count of days still needs one group per merchant and day."""
    tx = spark.table(cfg.table("transactions"))
    return _merchant_checksum(
        tx.groupBy("merchant_id").agg(*_plain_metrics(), F.countDistinct("txn_date").alias("active_days"))
    )


def single_scan_bitmap(spark: SparkSession, cfg: LabConfig) -> DataFrame:
    """One pass, with active days kept as bits, so the shuffle carries one row per merchant and task.

    This is exact, because the days are known in advance and fit in a few 64-bit integers.
    """
    tx = spark.table(cfg.table("transactions"))
    day = F.expr(_DAY)
    words = range((DAYS + 63) // 64)
    masks = [
        F.bit_or(F.when(F.floor(day / 64) == w, F.expr(f"shiftleft(1L, {_DAY} % 64)"))).alias(f"_days{w}")
        for w in words
    ]
    grouped = tx.groupBy("merchant_id").agg(*_plain_metrics(), *masks)
    active = reduce(lambda x, y: x + y, [F.coalesce(F.bit_count(f"_days{w}"), F.lit(0)) for w in words])
    return _merchant_checksum(grouped.withColumn("active_days", active.cast("bigint")))


_DAY = f"datediff(txn_date, DATE'{START_DATE}')"


def _plain_metrics() -> list:
    return [
        F.count("*").alias("transactions"),
        F.sum("amount").alias("amount"),
        F.count(F.when(F.col("txn_type") == "REFUND", 1)).alias("refunds"),
        F.coalesce(
            F.sum(F.when(F.col("channel") == "ONLINE", F.col("amount"))), F.lit(0).cast("decimal(22,2)")
        ).alias("online_amount"),
    ]


def _zero(column: str):
    return F.coalesce(F.col(column), F.lit(0).cast("decimal(22,2)"))


EXPERIMENTS = (
    Experiment(
        "python_udf",
        "Python UDF",
        "What does a Python function per row cost?",
        (
            Variant("python_udf", "baseline", _by_risk_band(python_risk_band), "Rule as a Python UDF"),
            Variant("pandas_udf", "alternative", _by_risk_band(pandas_risk_band), "Rule as a pandas UDF"),
            Variant("built_in", "optimized", _by_risk_band(native_risk_band), "Rule as a CASE expression"),
        ),
    ),
    Experiment(
        "late_filter",
        "Late filter",
        "Can a filter move ahead of removing duplicates?",
        (
            Variant("filter_last", "baseline", late_filter, "Deduplicate all rows, then filter"),
            Variant("filter_first", "optimized", early_filter, "Filter and select, then deduplicate"),
        ),
    ),
    Experiment(
        "repeated_scans",
        "Repeated scans",
        "What does one query per metric cost?",
        (
            Variant("scan_per_metric", "baseline", repeated_scans, "Five aggregations joined together"),
            Variant("single_scan", "alternative", single_scan, "One pass, conditional aggregation"),
            Variant("single_scan_bitmap", "optimized", single_scan_bitmap, "One pass, days counted as bits"),
        ),
    ),
    Experiment(
        "filter_pushdown",
        "Filter pushdown (control)",
        "Is it worth moving a filter ahead of a join by hand?",
        (
            Variant("filter_after_join", "baseline", filter_after_join, "Filter written after the join"),
            Variant("filter_before_join", "optimized", filter_before_join, "Filter written before the join"),
        ),
        control=True,
    ),
)
