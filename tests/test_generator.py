"""The generated data has the planted problems and is the same every time."""

from pyspark.sql import functions as F

from perflab import generator


def fingerprint(df):
    row_hash = F.xxhash64(*df.columns).cast("decimal(38,0)")
    return df.agg(F.count("*"), F.sum(row_hash)).first()


def test_same_data_whatever_the_partitioning(spark, cfg):
    first = fingerprint(generator.build_transactions(spark, cfg))
    second = fingerprint(generator.build_transactions(spark, cfg).repartition(7))
    other_seed = fingerprint(generator.build_transactions(spark, cfg.with_overrides(seed=1)))
    assert first == second
    assert first != other_seed


def test_transactions_schema(lab, spark):
    types = dict(spark.table(lab.table("transactions")).dtypes)
    assert types == {
        "txn_id": "bigint",
        "account_id": "bigint",
        "merchant_id": "bigint",
        "txn_date": "date",
        "amount": "decimal(12,2)",
        "country": "string",
        "channel": "string",
        "txn_type": "string",
        "description": "string",
    }


def test_no_nulls_and_valid_ranges(lab, spark):
    tx = spark.table(lab.table("transactions"))
    nulls = tx.select(*[F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in tx.columns]).first()
    assert set(nulls) == {0}
    low, high, first, last = tx.agg(
        F.min("amount"), F.max("amount"), F.min("txn_date"), F.max("txn_date")
    ).first()
    assert low > 0 and high <= 5000
    assert (str(first), str(last)) == ("2026-01-01", "2026-12-26")


def test_every_key_exists_in_its_dimension(lab, spark):
    tx = spark.table(lab.table("transactions"))
    for name, key in (("accounts", "account_id"), ("merchants", "merchant_id")):
        dim = spark.table(lab.table(name))
        assert dim.count() == dim.select(key).distinct().count() == getattr(lab.sizes, name)
        assert tx.join(dim, key, "left_anti").count() == 0


def test_duplicates_are_exact_copies(lab, spark):
    """The early filter is only valid because of this."""
    tx = spark.table(lab.table("transactions"))
    n = lab.sizes.transactions
    assert tx.count() == n + n // lab.duplicate_every
    assert tx.select("txn_id").distinct().count() == n
    assert tx.distinct().count() == n


def test_one_account_holds_half_the_rows(lab, spark):
    tx = spark.table(lab.table("transactions"))
    share = tx.where(F.col("account_id") == generator.HOT_ACCOUNT).count() / tx.count()
    assert abs(share - lab.hot_account_share) < 0.02


def test_file_layouts_hold_the_same_rows(lab, spark):
    prints = {fingerprint(spark.table(lab.table(t))) for t in generator.TABLES if t.startswith("trans")}
    assert len(prints) == 1
    files = {t["table"]: t["files"] for t in generator.describe_tables(spark, lab)}
    assert files["transactions_small_files"] == lab.sizes.small_files
    assert files["transactions_compacted"] < lab.sizes.small_files


def test_generating_again_changes_nothing(lab, spark):
    before = [fingerprint(spark.table(lab.table(t))) for t in generator.TABLES]
    generator.generate_all(spark, lab)
    assert before == [fingerprint(spark.table(lab.table(t))) for t in generator.TABLES]
