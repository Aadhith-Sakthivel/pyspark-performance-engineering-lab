"""Keep benchmark runs in a Delta table, so results survive the notebook session."""

from __future__ import annotations

from pyspark.sql import SparkSession

from .config import LabConfig
from .harness import Run

SCHEMA = """
    run_id STRING, experiment STRING, variant STRING, role STRING, repetition INT, started_at STRING,
    seconds DOUBLE, rows_processed BIGINT, results_match BOOLEAN, tasks INT,
    shuffle_read_mb DOUBLE, shuffle_write_mb DOUBLE, spill_mb DOUBLE, slowest_task_s DOUBLE,
    median_task_s DOUBLE
"""
TABLE = "benchmark_runs"


def save_runs(spark: SparkSession, cfg: LabConfig, runs: list[Run]) -> None:
    """Replace any earlier results of the same experiments, then add these."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {cfg.table(TABLE)} ({SCHEMA}) USING DELTA")
    names = ", ".join(f"'{name}'" for name in sorted({r.experiment for r in runs}))
    frame = spark.createDataFrame([tuple(r.as_dict().values()) for r in runs], SCHEMA)
    (
        frame.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"experiment IN ({names})")
        .saveAsTable(cfg.table(TABLE))
    )


def load_runs(spark: SparkSession, cfg: LabConfig) -> list[Run]:
    rows = spark.table(cfg.table(TABLE)).orderBy("experiment", "started_at", "variant").collect()
    return [Run(**r.asDict()) for r in rows]
