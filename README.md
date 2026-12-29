# PySpark performance lab

Nine common Spark performance problems, each written the slow way and the better way, timed side by side. Every run checks that both versions return the same result.

> This is a portfolio project. The data is synthetic, and the scenario is made up.

## The problem

A fictional payments company has a transaction pipeline that takes too long, although it has enough compute. The goals are to:

- find out why each step is slow before changing it
- change one thing at a time and measure the effect
- prove that the faster version returns the same answer
- say so when a change does not help

## Results

<!-- databricks-results -->
### Local run

Run on 29 December 2026 in Spark local mode with 4 cores and 8.08 million transactions. Each variant ran five times after a warm-up. The verdict is "faster" only if its slowest run beat the baseline's fastest run.

![Baseline and optimized run times](results/local/chart.png)

| Experiment | Baseline | Optimized | Median, s | Verdict |
|---|---|---|---:|---|
| Late filter | Deduplicate a year, then keep one month | Keep the month first | 10.20 to 1.38 | 7.4x speedup |
| Python UDF | Rule as a Python UDF | Rule as a `CASE` expression | 6.15 to 1.72 | 3.6x speedup |
| Repeated scans | One query per metric, joined | One pass, days counted as bits | 7.27 to 3.61 | 2.0x speedup |
| Coalesce or repartition | `coalesce(1)` | `repartition(1)` | 21.80 to 12.32 | 1.8x speedup |
| Partition count | `repartition(2000)` | No repartition | 8.77 to 4.99 | 1.8x speedup |
| Join strategy | Forced sort-merge join | Hint removed, Spark broadcasts | 5.50 to 3.47 | 1.6x speedup |
| Small files | 1,500 files | After `OPTIMIZE` | 1.79 to 1.28 | 1.4x speedup |
| Skewed join | Repartition on the skewed key | Repartition removed | 10.97 to 9.81 | No clear difference |
| Filter pushdown (control) | Filter after the join | Filter before the join | 0.85 to 0.77 | No clear difference |

All 24 variants are in [`summary.md`](results/local/summary.md) and all 120 timed runs in [`runs.csv`](results/local/runs.csv), with shuffle, spill and task times.

### What did not go as expected

- **Skew: the fix worked, but the job did not get faster.** Salting cut the slowest task from 6.0 to 2.6 seconds and removed 125 MB of spill. Total time did not improve, because the job also had to find the hot key, and with 4 cores the other tasks filled the wait.
- **One scan was not faster than five.** The plan showed why: a distinct count of days shuffled 139 MB. Counting days as bits cut the shuffle to 6 MB, and that version was twice as fast as the baseline.
- **Removing `repartition` was not the best option.** 32 partitions chosen by hand had the lowest median, 4.27 seconds against 4.99 with no repartition. Almost every merchant and day pair is its own group, so aggregating before the shuffle saves little.
- **A pandas UDF was no faster than a plain Python UDF.** Spark 4.2 already sends plain UDF data through Arrow.
- **Moving the filter by hand changed nothing.** Spark produced the same plan for both versions. A test checks this.

## How it works

```mermaid
flowchart LR
  gen["Generator<br/>seeded hashes, no randomness"]
  subgraph tables["Delta tables"]
    tx["transactions<br/>half of the rows on one account"]
    small["transactions_small_files"]
    compact["transactions_compacted"]
    dims["accounts, merchants"]
  end
  subgraph lab["Experiments"]
    base["Baseline"]
    alt["Alternative"]
    opt["Optimized"]
  end
  harness["Harness<br/>warm-up, rotating order, timing"]
  check{"Same result<br/>as the baseline?"}
  stop["Run stops"]
  runs["benchmark_runs"]
  report["Report<br/>median, range, verdict"]
  plans["Plans and operator counts"]
  gen --> tables --> lab --> harness --> check
  check -- no --> stop
  check -- yes --> runs --> report
  lab --> plans --> report
```

| Part | What it does |
|---|---|
| [`generator.py`](src/perflab/generator.py) | Builds the tables from hashes and a seed, with skew, duplicates and small files planted |
| [`experiments/`](src/perflab/experiments) | The slow and better versions of each query |
| [`harness.py`](src/perflab/harness.py) | Warms up, rotates the order, times each run and compares results |
| [`metrics.py`](src/perflab/metrics.py) | Shuffle, spill and task times from Spark's REST API, for local runs |
| [`plans.py`](src/perflab/plans.py) | Reads physical plans and counts their operators |
| [`report.py`](src/perflab/report.py) | Medians, ranges and verdicts |

**Stack:** PySpark, Spark SQL, Delta Lake, Unity Catalog, Python, pytest, GitHub Actions.

## Checking that results are correct

Each query ends in a small result, such as totals by category or a checksum over all merchants. The harness compares it with the other variants on every run, including warm-ups. A mismatch stops the run, so a wrong answer cannot be recorded as a speedup. Amounts are decimals, so sums match exactly.

## Run it on Databricks Free Edition

1. In Databricks, create a Git folder from this repository.
2. Open `notebooks/` and run `01_data_generation` to `07_benchmark_report` in order on serverless compute.
3. Use [the screenshot guide](docs/screenshot_guide.md) to capture results.

The default size is 30 million transactions. Change it in [`conf/lab.yml`](conf/lab.yml) if you want to use less of the daily quota. Everything is created in the schema `workspace.sparklab`.

## Run it locally

You need Python 3.11 or later, Java 17 or 21, about 8 GB of free memory and 3 GB of disk.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
python scripts/run_local.py --profile test -r 3    # a quick check on tiny data
python scripts/run_local.py                        # the full run
```

The first run downloads the Delta Lake JARs from Maven Central.

## Tests

```bash
ruff check .
pytest -q                         # everything, a few minutes
pytest -q tests/test_logic.py     # one second, no Spark
```

| Suite | Covers |
|---|---|
| `test_logic` | Configuration, verdicts, plan reading, the risk rule at its limits |
| `test_generator` | Same data for any partitioning, exact duplicates, skew, schema, safe reruns |
| `test_experiments` | All variants agree, wrong optimizations are caught, plans show what each variant claims |

`python scripts/check_notebooks.py` runs all seven notebooks on tiny data through Spark Connect, the API that serverless compute uses.

## What this project proves

- Each speedup above was measured, and both versions gave the same result.
- The reason for each one can be read in a plan or a stage metric.
- Changes that did not help are reported too.

## What this project does not prove

- **Speed at enterprise scale.** The data fits on one machine, and one machine has no network between executors.
- **That these ratios carry over.** They depend on data size, cores, file layout and Spark version.
- **Cost savings.** No bill was measured.

## More detail

- [Design decisions and limitations](docs/design_decisions.md)
- [Data dictionary](docs/data_dictionary.md)
- [Sample queries](sql/sample_queries.sql)
- [Interview questions with answers](docs/interview_questions.md)
