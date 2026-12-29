"""Stage metrics from Spark's own REST API, for local runs.

Databricks serverless has no Spark UI and no such API, so there `StageProbe.create` returns None and the
report leaves these columns empty instead of guessing. Bytes read are left
out because Spark's own figure was far below the real size of the Parquet files in local mode.
"""

from __future__ import annotations

import json
import time
import urllib.request

from pyspark.sql import SparkSession

FIELDS = (
    "tasks",
    "shuffle_read_mb",
    "shuffle_write_mb",
    "spill_mb",
    "slowest_task_s",
    "median_task_s",
)
_MB = 1024**2


class StageProbe:
    def __init__(self, base_url: str) -> None:
        self._base = base_url
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    @classmethod
    def create(cls, spark: SparkSession) -> StageProbe | None:
        try:
            context = spark.sparkContext
            url = context.uiWebUrl
        except Exception:  # Spark Connect raises here; there is no driver JVM to ask
            return None
        if not url:
            return None
        port = url.rsplit(":", 1)[1]
        return cls(f"http://localhost:{port}/api/v1/applications/{context.applicationId}")

    def _get(self, path: str):
        with self._opener.open(self._base + path, timeout=30) as response:
            return json.load(response)

    def _finished_stages(self) -> list[dict]:
        for _ in range(50):  # the UI updates a moment after the job ends
            stages = self._get("/stages")
            if not any(s["status"] == "ACTIVE" for s in stages):
                break
            time.sleep(0.1)
        return [s for s in stages if s["status"] == "COMPLETE"]

    def last_stage(self) -> int:
        return max((s["stageId"] for s in self._finished_stages()), default=-1)

    def since(self, stage_id: int) -> dict[str, float]:
        """Totals for all stages after `stage_id`, plus task times of the stage with the slowest task."""
        time.sleep(0.3)
        stages = [s for s in self._finished_stages() if s["stageId"] > stage_id]
        slowest, median = 0.0, 0.0
        for s in stages:
            quantiles = self._get(f"/stages/{s['stageId']}/{s['attemptId']}/taskSummary?quantiles=0.5,1.0")
            mid, top = quantiles["executorRunTime"]
            if top > slowest:
                slowest, median = top, mid
        return {
            "tasks": sum(s["numCompleteTasks"] for s in stages),
            "shuffle_read_mb": round(sum(s["shuffleReadBytes"] for s in stages) / _MB, 1),
            "shuffle_write_mb": round(sum(s["shuffleWriteBytes"] for s in stages) / _MB, 1),
            "spill_mb": round(sum(s["diskBytesSpilled"] for s in stages) / _MB, 1),
            "slowest_task_s": round(slowest / 1000, 2),
            "median_task_s": round(median / 1000, 2),
        }
