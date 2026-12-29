"""Synthetic card transactions with known problems built in.

Every value is a hash of the row number and the seed, so the same configuration gives the same data
whatever the cluster size or partitioning. No Python UDFs and no random() calls are used.

Problems built in on purpose:
* one "house" account owns about half of all transactions (join skew)
* one in `duplicate_every` transactions is sent twice, as an exact copy
* one table holds the same rows in thousands of small files
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import LabConfig

log = logging.getLogger(__name__)

HOT_ACCOUNT = 1
START_DATE = "2026-01-01"
DAYS = 360
TABLES = ("transactions", "transactions_small_files", "transactions_compacted", "accounts", "merchants")
# Keep Databricks from tidying the files of the small-file table behind our back.
_NO_AUTO_COMPACTION = {
    "delta.autoOptimize.optimizeWrite": "false",
    "delta.autoOptimize.autoCompact": "false",
}


def _uniform(seed: int, salt: str, buckets: int):
    """A repeatable integer in [0, buckets) for each row."""
    return F.pmod(F.xxhash64(F.col("id"), F.lit(seed), F.lit(salt)), F.lit(buckets))


def _pick(seed: int, salt: str, values: list[str]):
    return F.element_at(
        F.array(*[F.lit(v) for v in values]), (_uniform(seed, salt, len(values)) + 1).cast("int")
    )


def build_transactions(spark: SparkSession, cfg: LabConfig) -> DataFrame:
    s, n = cfg.seed, cfg.sizes
    is_hot = _uniform(s, "hot", 10_000) < int(cfg.hot_account_share * 10_000)
    day = _uniform(s, "day", DAYS).cast("int")
    base = spark.range(n.transactions).select(
        F.col("id").alias("txn_id"),
        F.when(is_hot, F.lit(HOT_ACCOUNT).cast("long"))
        .otherwise(_uniform(s, "account", n.accounts - 1) + 2)
        .alias("account_id"),
        (_uniform(s, "merchant", n.merchants) + 1).alias("merchant_id"),
        F.date_add(F.to_date(F.lit(START_DATE)), day).alias("txn_date"),
        ((_uniform(s, "amount", 500_000) + 1) / F.lit(100)).cast("decimal(12,2)").alias("amount"),
        _pick(s, "country", ["SG", "AE", "DE", "NL", "IE", "IN", "GB", "US"]).alias("country"),
        _pick(s, "channel", ["POS", "ONLINE", "ATM", "TRANSFER"]).alias("channel"),
        F.when(_uniform(s, "refund", 100) < 5, "REFUND").otherwise("PURCHASE").alias("txn_type"),
        F.concat(F.lit("card payment ref "), F.sha1(F.col("id").cast("string"))).alias("description"),
    )
    resent = base.where(F.pmod("txn_id", F.lit(cfg.duplicate_every)) == 7 % cfg.duplicate_every)
    return base.unionByName(resent)


def build_accounts(spark: SparkSession, cfg: LabConfig) -> DataFrame:
    s = cfg.seed
    return spark.range(1, cfg.sizes.accounts + 1).select(
        F.col("id").alias("account_id"),
        _pick(s, "segment", ["RETAIL", "PREMIUM", "BUSINESS", "CORPORATE"]).alias("segment"),
        (_uniform(s, "branch", 200) + 1).cast("int").alias("branch_id"),
        ((_uniform(s, "fee", 200) + 1) / F.lit(10_000)).cast("decimal(6,4)").alias("fee_rate"),
        F.sha2(F.col("id").cast("string"), 256).alias("holder_token"),
    )


def build_merchants(spark: SparkSession, cfg: LabConfig) -> DataFrame:
    s = cfg.seed
    return spark.range(1, cfg.sizes.merchants + 1).select(
        F.col("id").alias("merchant_id"),
        F.concat(F.lit("Merchant "), F.col("id").cast("string")).alias("merchant_name"),
        _pick(s, "category", ["GROCERY", "TRAVEL", "FUEL", "DINING", "RETAIL", "HEALTH"]).alias("category"),
        ((_uniform(s, "mfee", 300) + 1) / F.lit(10_000)).cast("decimal(6,4)").alias("merchant_fee"),
    )


def _save(df: DataFrame, table: str, properties: dict[str, str] | None = None) -> None:
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    for key, value in (properties or {}).items():
        writer = writer.option(key, value)
    writer.saveAsTable(table)
    log.info("wrote %s", table)


def generate_all(spark: SparkSession, cfg: LabConfig) -> None:
    """Create every table. Running it again replaces them with the same rows."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.namespace}")
    if cfg.catalog:  # Unity Catalog only: stop background compaction of the small-file table
        spark.sql(f"ALTER SCHEMA {cfg.namespace} DISABLE PREDICTIVE OPTIMIZATION")
    _save(build_accounts(spark, cfg), cfg.table("accounts"))
    _save(build_merchants(spark, cfg), cfg.table("merchants"))
    # Rows sorted into files by date, so a date filter can skip files.
    _save(build_transactions(spark, cfg).repartitionByRange(32, "txn_date"), cfg.table("transactions"))

    rows = spark.table(cfg.table("transactions"))
    for name in ("transactions_small_files", "transactions_compacted"):
        _save(rows.repartition(cfg.sizes.small_files, "txn_id"), cfg.table(name), _NO_AUTO_COMPACTION)
    spark.sql(f"OPTIMIZE {cfg.table('transactions_compacted')}")


def describe_tables(spark: SparkSession, cfg: LabConfig) -> list[dict]:
    """Rows, files and size of each table."""
    out = []
    for name in TABLES:
        detail = spark.sql(f"DESCRIBE DETAIL {cfg.table(name)}").select("numFiles", "sizeInBytes").first()
        out.append(
            {
                "table": name,
                "rows": spark.table(cfg.table(name)).count(),
                "files": detail["numFiles"],
                "size_mb": round(detail["sizeInBytes"] / 1024**2, 1),
            }
        )
    return out


def drop_all(spark: SparkSession, cfg: LabConfig) -> None:
    """Drop this lab's schema and everything in it."""
    spark.sql(f"DROP SCHEMA IF EXISTS {cfg.namespace} CASCADE")
