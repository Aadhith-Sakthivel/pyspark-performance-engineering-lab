"""Configuration, statistics and plan reading. No Spark, runs in a second."""

from collections import namedtuple

import pytest

from perflab.config import load_config
from perflab.experiments import ALL
from perflab.experiments.base import Experiment, Variant
from perflab.experiments.code_patterns import make_risk_band
from perflab.harness import Run, canonical, rotation
from perflab.plans import normalise, operator_counts
from perflab.report import markdown, read_csv, summarise, verdict, write_csv


def make_run(variant, role, seconds, repetition=1):
    return Run("r1", "exp", variant, role, repetition, "2026-12-29T00:00:00Z", seconds, 100, True)


@pytest.mark.parametrize(
    "change",
    [
        {"schema": "x; DROP TABLE y"},
        {"catalog": "a.b"},
        {"hot_account_share": 1.0},
        {"repetitions": 0},
        {"duplicate_every": 1},
        {"profile": "missing"},
    ],
)
def test_bad_configuration_is_rejected(change):
    with pytest.raises(ValueError):
        load_config(**{"profile": "test", **change})


def test_table_names_follow_the_catalog():
    assert load_config().table("t") == "workspace.sparklab.t"
    assert load_config(catalog=None).table("t") == "sparklab.t"


def test_experiments_need_one_baseline_and_one_optimized():
    only_baseline = (Variant("a", "baseline", None, ""),)
    with pytest.raises(ValueError, match="exactly one"):
        Experiment("x", "x", "x", only_baseline)
    assert len({e.name for e in ALL}) == len(ALL)


def test_rotation_gives_every_variant_every_position():
    variants = ALL[0].variants
    firsts = {rotation(variants, i)[0].name for i in range(len(variants))}
    assert firsts == {v.name for v in variants}


def test_verdict_needs_separate_ranges():
    assert verdict([10, 11, 12], [5, 6, 7]) == "faster"
    assert verdict([5, 6, 7], [10, 11, 12]) == "slower"
    assert verdict([10, 11, 12], [5, 6, 10.5]) == "no clear difference"
    assert verdict([10, 11], [1, 2]) == "too few runs"


def test_summary_uses_medians():
    runs = [make_run("slow", "baseline", s) for s in (10, 12, 50)]
    runs += [make_run("fast", "optimized", s) for s in (4, 3, 5)]
    slow, fast = summarise(runs)
    assert (slow.median_s, slow.verdict) == (12, "baseline")
    assert (fast.median_s, fast.vs_baseline, fast.verdict) == (4, 3.0, "faster")
    assert "| exp | fast | 4.00 | 3.00 to 5.00 | 3.00x | faster |" in markdown([slow, fast])


def test_summary_without_a_baseline_fails():
    with pytest.raises(ValueError, match="no baseline"):
        summarise([make_run("fast", "optimized", 1)])


def test_csv_has_one_line_per_run(tmp_path):
    write_csv([make_run("a", "baseline", 1), make_run("a", "baseline", 2, 2)], tmp_path / "runs.csv")
    lines = (tmp_path / "runs.csv").read_text().splitlines()
    assert len(lines) == 3 and lines[0].startswith("run_id,experiment,variant")
    assert read_csv(tmp_path / "runs.csv") == [make_run("a", "baseline", 1), make_run("a", "baseline", 2, 2)]


def test_canonical_ignores_row_and_column_order():
    ab, ba = namedtuple("R", "a b"), namedtuple("R", "b a")
    for kind in (ab, ba):
        kind.asDict = kind._asdict
    assert canonical([ab(1, 2), ab(3, 4)]) == canonical([ba(4, 3), ba(2, 1)])
    assert canonical([ab(1, 2)]) != canonical([ab(1, 3)])


def test_operator_counts_read_only_the_final_tree():
    plan = """== Physical Plan ==
AdaptiveSparkPlan (9)
+- == Final Plan ==
   * HashAggregate (5)
   +- * SortMergeJoin(skew=true) Inner (4)
      :- * Sort (2)
      :  +- Exchange (1)
      +- PhotonBroadcastHashJoin Inner (3)
         +- PhotonScan parquet workspace.x (0)
+- == Initial Plan ==
   Exchange (8)

(1) Exchange
Arguments: hashpartitioning
"""
    counts = operator_counts(plan)
    assert counts == {"BroadcastHashJoin": 1, "Exchange": 1, "Scan": 1, "Sort": 1, "SortMergeJoin": 1}


def test_operator_counts_read_a_databricks_plan_that_has_not_run():
    plan = """== Physical Plan ==
AdaptiveSparkPlan (9)
+- == Initial Plan ==
   ColumnarToRow (8)
   +- PhotonResultStage (7)
      +- PhotonGroupingAgg (6)
         +- PhotonShuffleExchangeSource (5)
            +- PhotonShuffleMapStage (4)
               +- PhotonShuffleExchangeSink (3)
                  +- PhotonScan parquet workspace.x (1)

(1) PhotonScan parquet workspace.x
"""
    assert operator_counts(plan) == {"Exchange": 1, "Scan": 1}


def test_normalise_removes_expression_ids():
    assert normalise("a#12L + b#3, [plan_id=45]") == normalise("a#99L + b#7, [plan_id=1]")


@pytest.mark.parametrize(
    "cents, country, channel, band",
    [
        (400_000, "DE", "POS", "HIGH"),
        (399_999, "DE", "POS", "LOW"),
        (400_000, "SG", "POS", "LOW"),
        (100_000, "SG", "ONLINE", "MEDIUM"),
        (99_999, "SG", "ONLINE", "LOW"),
        (400_000, "DE", "ONLINE", "HIGH"),
        (None, "SG", "ONLINE", "UNKNOWN"),
    ],
)
def test_risk_rule(cents, country, channel, band):
    assert make_risk_band()(cents, country, channel) == band
