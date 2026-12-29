"""A Spark session for laptops and CI. Databricks supplies its own."""

from __future__ import annotations

import os
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def local_session(home: Path, cores: str = "*", memory: str = "6g", ui: bool = True) -> SparkSession:
    builder = (
        SparkSession.builder.master(f"local[{cores}]")
        .appName("perflab")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", str(home / "warehouse"))
        .config("spark.local.dir", str(home / "tmp"))
        .config("spark.driver.memory", memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")  # same as serverless
        .config("spark.ui.enabled", str(ui).lower())
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.ui.retainedStages", "5000")
    )
    jars = os.environ.get("PERFLAB_DELTA_JARS")  # comma-separated paths, for machines without Maven access
    builder = builder.config("spark.jars", jars) if jars else configure_spark_with_delta_pip(builder)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    return session
