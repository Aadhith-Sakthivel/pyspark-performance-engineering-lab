"""Run every notebook on tiny data through Spark Connect, the API that Databricks serverless uses.

This catches calls that work in classic Spark and fail on serverless. It does not replace a real run.

    pip install grpcio grpcio-status googleapis-common-protos zstandard
    python scripts/check_notebooks.py
"""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    work = Path(tempfile.mkdtemp(prefix="perflab-"))
    repo = work / "repo"
    ignore = shutil.ignore_patterns(".lab", ".git", ".venv", "results", "__pycache__")
    shutil.copytree(ROOT, repo, ignore=ignore)
    conf = repo / "conf" / "lab.yml"
    text = conf.read_text().replace("catalog: workspace", "catalog: null")
    conf.write_text(
        text.replace("profile: databricks", "profile: test").replace("repetitions: 5", "repetitions: 3")
    )

    from pyspark.sql import SparkSession

    builder = SparkSession.builder.remote("local[2]").config("spark.sql.warehouse.dir", str(work / "wh"))
    builder = builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
        "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    jars = os.environ.get("PERFLAB_DELTA_JARS")
    if jars:
        builder = builder.config("spark.jars", jars)
    else:
        builder = builder.config("spark.jars.packages", "io.delta:delta-spark_4.2_2.13:4.4.1")
    spark = builder.getOrCreate()

    os.chdir(repo / "notebooks")
    for notebook in sorted(Path(".").glob("*.py")):
        print(f"== {notebook}", flush=True)
        scope = {"spark": spark, "display": lambda df: df.show(50, truncate=60), "__name__": "__main__"}
        exec(compile(notebook.read_text(), str(notebook), "exec"), scope)  # our own files
    written = sorted(p.name for p in (repo / "results" / "databricks").iterdir())
    assert written == ["environment.json", "runs.csv", "summary.md"], written
    spark.stop()
    print("All notebooks ran")


if __name__ == "__main__":
    sys.exit(main())
