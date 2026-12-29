"""Run the lab on this machine and write the results to results/local.

python scripts/run_local.py                          # everything
python scripts/run_local.py --only skewed_join       # one experiment
python scripts/run_local.py --profile test -r 3      # a quick check that it works
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import platform
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from perflab import generator, plans, report  # noqa: E402
from perflab.config import load_config  # noqa: E402
from perflab.experiments import ALL, BY_NAME  # noqa: E402
from perflab.harness import run_experiment  # noqa: E402
from perflab.local import local_session  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--profile", default="local")
    parser.add_argument("--only", nargs="*", choices=sorted(BY_NAME), help="experiments to run")
    parser.add_argument("-r", "--repetitions", type=int, default=5)
    parser.add_argument("--home", type=Path, default=ROOT / ".lab", help="where tables are kept")
    parser.add_argument("--out", type=Path, default=ROOT / "results" / "local")
    parser.add_argument("--regenerate", action="store_true", help="rebuild the tables")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("py4j").setLevel(logging.ERROR)

    cfg = load_config(profile=args.profile, catalog=None, repetitions=args.repetitions)
    home = args.home / args.profile
    spark = local_session(home)
    ready = home / "ready"
    if args.regenerate or not ready.exists():
        generator.generate_all(spark, cfg)
        ready.touch()
    else:  # the in-memory catalog forgets tables between sessions, the files stay
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.namespace}")
        for name in generator.TABLES:
            path = home / "warehouse" / f"{cfg.schema}.db" / name
            spark.sql(f"CREATE TABLE IF NOT EXISTS {cfg.table(name)} USING DELTA LOCATION '{path}'")
    tables = generator.describe_tables(spark, cfg)

    run_id = time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    chosen = [BY_NAME[n] for n in args.only] if args.only else list(ALL)
    csv_path = args.out / "runs.csv"
    # With --only, keep earlier results of the other experiments.
    kept = report.read_csv(csv_path) if args.only and csv_path.exists() else []
    runs = [r for r in kept if r.experiment not in args.only]
    (args.out / "plans").mkdir(parents=True, exist_ok=True)
    for experiment in chosen:
        for variant in experiment.variants:
            text = plans.explain_text(variant.build(spark, cfg)).replace(str(home), "<lab>")
            (args.out / "plans" / f"{experiment.name}__{variant.name}.txt").write_text(text)
        runs += run_experiment(spark, cfg, experiment, run_id)
        names = list(BY_NAME)
        runs.sort(key=lambda r: names.index(r.experiment))
        report.write_csv(runs, csv_path)

    summary = report.markdown(report.summarise(runs))
    (args.out / "summary.md").write_text(summary)
    environment = {
        "last_run_id": run_id,
        "where": "local mode, one machine",
        "spark": spark.version,
        "python": platform.python_version(),
        "cores": os.cpu_count(),
        "profile": args.profile,
        "warmups": cfg.warmups,
        "repetitions": cfg.repetitions,
        "tables": tables,
    }
    (args.out / "environment.json").write_text(json.dumps(environment, indent=2) + "\n")
    print(summary)
    spark.stop()


if __name__ == "__main__":
    main()
