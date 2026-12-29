"""Every variant must return the same answer, and must do what its name says."""

import pytest
from pyspark.sql import functions as F

from perflab import harness, store
from perflab.experiments import ALL, BY_NAME, Experiment, Variant
from perflab.experiments.code_patterns import native_risk_band, pandas_risk_band, python_risk_band
from perflab.experiments.joins import find_hot_keys, salted_join
from perflab.metrics import FIELDS
from perflab.plans import explain_text, normalise, operator_counts


def operators(spark, cfg, experiment, variant):
    chosen = next(v for v in BY_NAME[experiment].variants if v.name == variant)
    return operator_counts(explain_text(chosen.build(spark, cfg)))


@pytest.mark.parametrize("experiment", ALL, ids=lambda e: e.name)
def test_all_variants_agree(experiment, lab, spark):
    runs = harness.run_experiment(spark, lab, experiment, "test")
    assert [r.variant for r in runs] == [v.name for v in experiment.variants]
    assert all(r.results_match and r.seconds > 0 for r in runs)
    assert all(getattr(r, field) is not None for r in runs for field in FIELDS)


def test_a_wrong_optimization_is_caught(lab, spark):
    def forgets_duplicates(spark, cfg):
        return spark.table(cfg.table("transactions")).agg(F.count("*").alias("n"))

    def correct(spark, cfg):
        return spark.table(cfg.table("transactions")).agg(F.countDistinct("txn_id").alias("n"))

    broken = Experiment(
        "broken",
        "",
        "",
        (Variant("right", "baseline", correct, ""), Variant("wrong", "optimized", forgets_duplicates, "")),
    )
    with pytest.raises(harness.ResultMismatch, match="wrong"):
        harness.run_experiment(spark, lab, broken, "test")


def test_an_empty_result_is_not_a_match(lab, spark):
    def nothing(spark, cfg):
        return spark.table(cfg.table("merchants")).where("1 = 0")

    empty = Experiment(
        "empty", "", "", (Variant("a", "baseline", nothing, ""), Variant("b", "optimized", nothing, ""))
    )
    with pytest.raises(harness.ResultMismatch, match="no rows"):
        harness.run_experiment(spark, lab, empty, "test")


def test_join_plans(lab, spark):
    assert "SortMergeJoin" in operators(spark, lab, "join_strategy", "sort_merge")
    assert "BroadcastHashJoin" in operators(spark, lab, "join_strategy", "no_hint")
    for variant in ("manual_repartition", "left_to_spark", "salted"):
        assert "SortMergeJoin" in operators(spark, lab, "skewed_join", variant)


@pytest.mark.parametrize("variant, splits", [("left_to_spark", True), ("manual_repartition", False)])
def test_manual_repartition_stops_aqe_splitting_the_hot_key(variant, splits, lab, spark):
    """Thresholds are lowered so tiny data counts as skewed. The real runs use Spark's defaults."""
    low = {
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "20KB",
        "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "2",
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": "20KB",
        "spark.sql.shuffle.partitions": "16",
    }
    before = {key: spark.conf.get(key) for key in low}
    for key, value in low.items():
        spark.conf.set(key, value)
    try:
        chosen = next(v for v in BY_NAME["skewed_join"].variants if v.name == variant)
        df = chosen.build(spark, lab)
        df.collect()
        final_plan = df._jdf.queryExecution().executedPlan().toString().split("Initial Plan")[0]
    finally:
        for key, value in before.items():
            spark.conf.set(key, value)
    assert ("skew=true" in final_plan) == splits


def test_scan_counts(lab, spark):
    assert operators(spark, lab, "repeated_scans", "scan_per_metric")["Scan"] == 5
    assert operators(spark, lab, "repeated_scans", "single_scan")["Scan"] == 1
    assert operators(spark, lab, "repeated_scans", "single_scan_bitmap")["Scan"] == 1


def test_only_the_udf_versions_leave_the_jvm(lab, spark):
    leaves = {"BatchEvalPython", "ArrowEvalPython"}
    assert leaves & set(operators(spark, lab, "python_udf", "python_udf"))
    assert leaves & set(operators(spark, lab, "python_udf", "pandas_udf"))
    assert not leaves & set(operators(spark, lab, "python_udf", "built_in"))


def test_spark_already_moves_the_filter(lab, spark):
    """The control: both spellings compile to the same plan, so there is nothing to gain."""
    after, before = (
        normalise(explain_text(v.build(spark, lab))) for v in BY_NAME["filter_pushdown"].variants
    )
    assert after == before


def test_risk_rule_versions_agree_on_edges(spark):
    rows = [
        (cents, country, channel)
        for cents in (None, 1, 99_999, 100_000, 399_999, 400_000)
        for country in ("SG", "AE", "DE")
        for channel in ("ONLINE", "POS")
    ]
    df = spark.createDataFrame(rows, "cents bigint, country string, channel string")
    cols = [F.col(c) for c in df.columns]
    out = df.select(python_risk_band(*cols), pandas_risk_band(*cols), native_risk_band(*cols)).collect()
    assert len(out) == len(rows)
    assert all(python == arrow == native for python, arrow, native in out)
    assert {r[0] for r in out} == {"UNKNOWN", "LOW", "MEDIUM", "HIGH"}


@pytest.mark.parametrize("hot", [[], [1], [1, 2]])
def test_salting_keeps_every_row_once(hot, lab, spark):
    tx, accounts = spark.table(lab.table("transactions")), spark.table(lab.table("accounts"))
    salted = salted_join(tx, accounts, "account_id", hot, 8, "txn_id")
    plain = tx.join(accounts, "account_id")
    assert salted.columns == plain.columns
    assert salted.exceptAll(plain).count() == plain.exceptAll(salted).count() == 0


def test_hot_keys_are_found(lab, spark):
    tx = spark.table(lab.table("transactions"))
    assert find_hot_keys(tx, "account_id") == [1]
    assert find_hot_keys(tx, "merchant_id") == []


def test_saved_runs_are_replaced_not_added(lab, spark):
    experiment = BY_NAME["filter_pushdown"]
    runs = harness.run_experiment(spark, lab, experiment, "first")
    store.save_runs(spark, lab, runs)
    store.save_runs(spark, lab, runs)
    assert sorted(store.load_runs(spark, lab), key=str) == sorted(runs, key=str)
