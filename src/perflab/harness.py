"""Run experiments, time them and check that every variant returns the same answer.

How the timing is kept fair:
* each variant runs once unrecorded first, so nobody pays for a cold cache or JVM warm-up
* variants take turns, and the order rotates each round, so drift affects all of them alike
* the clock covers building, planning and collecting a small final result, nothing else
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime

from pyspark.sql import SparkSession

from .config import LabConfig
from .experiments import Experiment, Variant
from .metrics import FIELDS, StageProbe

log = logging.getLogger(__name__)


class ResultMismatch(AssertionError):
    """An optimized query returned something different from its baseline."""


@dataclass(frozen=True)
class Run:
    run_id: str
    experiment: str
    variant: str
    role: str
    repetition: int
    started_at: str
    seconds: float
    rows_processed: int
    results_match: bool
    tasks: int | None = None
    shuffle_read_mb: float | None = None
    shuffle_write_mb: float | None = None
    spill_mb: float | None = None
    slowest_task_s: float | None = None
    median_task_s: float | None = None

    def as_dict(self) -> dict:
        return asdict(self)


def canonical(rows: Iterable) -> list[tuple]:
    """Rows as sorted tuples of text, so column order in memory and row order do not matter."""
    return sorted(tuple((k, str(v)) for k, v in sorted(r.asDict().items())) for r in rows)


def _execute(spark: SparkSession, cfg: LabConfig, variant: Variant) -> tuple[float, list[tuple]]:
    start = time.perf_counter()
    rows = variant.build(spark, cfg).collect()
    seconds = time.perf_counter() - start
    if not rows:
        raise ResultMismatch(f"{variant.name} returned no rows, so there is nothing to compare")
    return seconds, canonical(rows)


def rotation(variants: tuple[Variant, ...], round_no: int) -> tuple[Variant, ...]:
    shift = round_no % len(variants)
    return variants[shift:] + variants[:shift]


def run_experiment(spark: SparkSession, cfg: LabConfig, experiment: Experiment, run_id: str) -> list[Run]:
    probe = StageProbe.create(spark)
    rows_processed = spark.table(cfg.table("transactions")).count()
    expected: list[tuple] | None = None
    runs: list[Run] = []
    for round_no in range(cfg.warmups + cfg.repetitions):
        repetition = round_no - cfg.warmups + 1
        for variant in rotation(experiment.variants, round_no):
            before = probe.last_stage() if probe else -1
            started_at = datetime.now(UTC).isoformat(timespec="milliseconds")
            seconds, result = _execute(spark, cfg, variant)
            expected = expected or result
            if result != expected:
                raise ResultMismatch(f"{experiment.name}: {variant.name} does not match the other variants")
            if repetition < 1:
                continue
            stage_metrics = probe.since(before) if probe else dict.fromkeys(FIELDS)
            runs.append(
                Run(
                    run_id=run_id,
                    experiment=experiment.name,
                    variant=variant.name,
                    role=variant.role,
                    repetition=repetition,
                    started_at=started_at,
                    seconds=round(seconds, 3),
                    rows_processed=rows_processed,
                    results_match=True,
                    **stage_metrics,
                )
            )
            log.info("%-18s %-20s #%d  %7.2f s", experiment.name, variant.name, repetition, seconds)
    return runs
