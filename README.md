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

### Databricks run

Run on 29 December 2026 on Databricks Free Edition, serverless compute, with 30.3 million transactions. Each variant ran five times after a warm-up. The verdict is "faster" only if its slowest run beat the baseline's fastest run.

![Baseline and optimized run times on Databricks](results/databricks/chart.png)

| Experiment | Baseline | Optimized | Median, s | Verdict |
|---|---|---|---:|---|
| Python UDF | Rule as a Python UDF | Rule as a `CASE` expression | 22.64 to 0.70 | 32.1x speedup |
| Late filter | Deduplicate a year, then keep one month | Keep the month first | 3.98 to 0.86 | 4.6x speedup |
| Partition count | `repartition(2000)` | No repartition | 5.14 to 1.14 | 4.5x speedup |
| Join strategy | Forced sort-merge join | Hint removed, Spark broadcasts | 3.32 to 0.84 | 3.9x speedup |
| Coalesce or repartition | `coalesce(1)` | `repartition(1)` | 24.44 to 6.33 | 3.9x speedup |
| Skewed join | Repartition on the skewed key | Repartition removed | 24.97 to 7.86 | 3.2x speedup |
| Repeated scans | One query per metric, joined | One pass, days counted as bits | 1.71 to 1.01 | 1.7x speedup |
| Small files | 2,000 files | 17 files after `OPTIMIZE` | 0.70 to 0.48 | 1.5x speedup |
| Filter pushdown (control) | Filter after the join | Filter before the join | 0.60 to 0.60 | No clear difference |

All 24 variants are in [`summary.md`](results/databricks/summary.md) and all 120 timed runs in [`runs.csv`](results/databricks/runs.csv). [Screenshots](#screenshots) are below.

### Local run

The same code on the same day in Spark local mode, with 4 cores and 8.08 million transactions. Local runs also record shuffle, spill and task times for every run.

| Experiment | Median, s | Verdict |
|---|---:|---|
| Late filter | 10.20 to 1.38 | 7.4x speedup |
| Python UDF | 6.15 to 1.72 | 3.6x speedup |
| Repeated scans | 7.27 to 3.61 | 2.0x speedup |
| Coalesce or repartition | 21.80 to 12.32 | 1.8x speedup |
| Partition count | 8.77 to 4.99 | 1.8x speedup |
| Join strategy | 5.50 to 3.47 | 1.6x speedup |
| Small files (1,500 files) | 1.79 to 1.28 | 1.4x speedup |
| Skewed join | 10.97 to 9.81 | No clear difference |
| Filter pushdown (control) | 0.85 to 0.77 | No clear difference |

See the [chart](results/local/chart.png), [`summary.md`](results/local/summary.md) and [`runs.csv`](results/local/runs.csv).

### What did not go as expected

- **The skewed join got faster on Databricks, but not because of the skew.** The [query profiles](#screenshots) show that both versions wrote 1,024 shuffle partitions. With the manual repartition, Spark read them as 1,031 small pieces. Without it, Spark combined them into 17. Total task time fell from 160.6 to 47.8 seconds. The extra 7 pieces suggest that Databricks split the hot partition even in the baseline.
- **Locally, the same fix made no clear difference.** Salting cut the slowest task from 6.0 to 2.6 seconds, but with 4 cores the other tasks had filled the wait.
- **Salting was not the best fix.** On Databricks it was 2.6x as fast as the baseline, but removing the repartition was better and is less code.
- **One scan was hardly faster than five.** It was slower locally and 1.08x as fast on Databricks. The local plan showed why: a distinct count of days shuffled 139 MB. Counting days as bits cut that to 6 MB.
- **`coalesce(1)` did the same work, one task at a time.** On Databricks both versions used about 24 seconds of task time. `repartition(1)` ran almost four tasks at once, and `coalesce(1)` ran one.
- **Part of the join speedup is Photon.** The Databricks plan shows that the forced sort-merge join leaves Photon, the faster engine, for the join and the steps after it. The broadcast plan stays in it. So the 3.9x is not only the cost of the shuffle.
- **A pandas UDF helped only on Databricks.** It was 2.9x as fast as a plain UDF there and no faster locally.
- **Moving the filter by hand changed nothing.** Spark produced the same plan for both versions in both places. A test checks this.

## Screenshots

From the Databricks run on 29 December 2026.

**The generated tables**

![Row counts, file counts and sizes of the five tables](screenshots/01_tables.png)

**Half of the rows land in one partition, and salting spreads them out**

![Largest partition of 15.4 million rows before salting and 2.1 million after](screenshots/02_skew.png)

**The plan of the forced sort-merge join**

![Physical plan with a sort-merge join after two Photon shuffles](screenshots/03_plans.png)

**Timings of the skewed join**

![Fifteen timed runs of the skewed join and their medians](screenshots/04_skew_results.png)

**The benchmark report, first 14 of 24 variants**

![Medians, ranges and speedups by variant](screenshots/05_benchmark_report.png)

**Task time recorded by Databricks in `system.query.history`**

![Run time, task time and tasks at once for three experiments](screenshots/06_query_history.png)
**Query profile of the skewed join with the manual repartition: 1,031 partitions read**

![Query profile with 1,024 partitions written and 1,031 read](screenshots/07_profile_baseline.png)

**The same join without it: 17 partitions read**

![Query profile with 1,024 partitions written and 17 read](screenshots/08_profile_optimized.png)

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
- Most of the reasons can be read in a plan, a stage metric or the query history. Where the cause was not checked, the text does not give one.
- Changes that did not help are reported too.

## What this project does not prove

- **Speed at enterprise scale.** 30 million rows is small, and Free Edition compute is small too.
- **That these ratios carry over.** The two runs here already differ a lot. Ratios depend on data size, cores, file layout and engine.
- **Cost savings.** No bill was measured.

## More detail

- [Design decisions and limitations](docs/design_decisions.md)
- [Data dictionary](docs/data_dictionary.md)
- [Sample queries](sql/sample_queries.sql)
- [Interview questions with answers](docs/interview_questions.md)
