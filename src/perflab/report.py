"""Turn raw timings into a summary, without claiming more than the runs show."""

from __future__ import annotations

import csv
import statistics
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from .experiments.base import ROLES
from .harness import Run

MIN_RUNS = 3


@dataclass(frozen=True)
class Summary:
    experiment: str
    variant: str
    role: str
    runs: int
    median_s: float
    min_s: float
    max_s: float
    vs_baseline: float  # baseline median divided by this median; above 1 means faster
    verdict: str


def verdict(baseline: list[float], other: list[float]) -> str:
    """Only call a difference when the two sets of timings do not overlap at all."""
    if min(len(baseline), len(other)) < MIN_RUNS:
        return "too few runs"
    if max(other) < min(baseline):
        return "faster"
    if min(other) > max(baseline):
        return "slower"
    return "no clear difference"


def summarise(runs: Iterable[Run]) -> list[Summary]:
    seconds: dict[tuple[str, str], list[float]] = defaultdict(list)
    roles: dict[tuple[str, str], str] = {}
    for run in runs:
        seconds[run.experiment, run.variant].append(run.seconds)
        roles[run.experiment, run.variant] = run.role
    baselines = {exp: seconds[exp, var] for (exp, var), role in roles.items() if role == "baseline"}
    order = {name: i for i, (name, _) in reversed(list(enumerate(seconds)))}
    out = []
    # Experiments in the order they ran, baseline first within each.
    for (experiment, variant), times in sorted(
        seconds.items(), key=lambda item: (order[item[0][0]], ROLES.index(roles[item[0]]))
    ):
        if experiment not in baselines:
            raise ValueError(f"{experiment} has no baseline runs")
        base, role = baselines[experiment], roles[experiment, variant]
        out.append(
            Summary(
                experiment=experiment,
                variant=variant,
                role=role,
                runs=len(times),
                median_s=round(statistics.median(times), 2),
                min_s=round(min(times), 2),
                max_s=round(max(times), 2),
                vs_baseline=round(statistics.median(base) / statistics.median(times), 2),
                verdict="baseline" if role == "baseline" else verdict(base, times),
            )
        )
    return out


def markdown(summaries: list[Summary]) -> str:
    lines = [
        "| Experiment | Variant | Median s | Range s | Against baseline | Verdict |",
        "|---|---|---:|---:|---:|---|",
    ]
    for s in summaries:
        ratio = "" if s.role == "baseline" else f"{s.vs_baseline:.2f}x"
        lines.append(
            f"| {s.experiment} | {s.variant} | {s.median_s:.2f} | {s.min_s:.2f} to {s.max_s:.2f} "
            f"| {ratio} | {s.verdict} |"
        )
    return "\n".join(lines) + "\n"


def write_csv(runs: list[Run], path: str | Path) -> None:
    rows = [r.as_dict() for r in runs]
    with open(path, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def read_csv(path: str | Path) -> list[Run]:
    casts = {"repetition": int, "seconds": float, "rows_processed": int, "tasks": int}
    text = {"run_id", "experiment", "variant", "role", "started_at"}
    runs = []
    with open(path, newline="") as handle:
        for row in csv.DictReader(handle):
            row["results_match"] = row["results_match"] == "True"
            for name, value in row.items():
                if name not in text and name != "results_match":
                    row[name] = casts.get(name, float)(value) if value else None
            runs.append(Run(**row))
    return runs
