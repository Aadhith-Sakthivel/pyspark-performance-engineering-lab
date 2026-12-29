"""Read physical plans. Works on classic Spark and on Databricks serverless, which has no Spark UI."""

from __future__ import annotations

import contextlib
import io
import re
from collections import Counter

from pyspark.sql import DataFrame

# Operators that explain most performance problems. Photon, the Databricks engine, adds the prefix "Photon".
OPERATORS = (
    "SortMergeJoin",
    "BroadcastHashJoin",
    "ShuffledHashJoin",
    "Exchange",
    "BroadcastExchange",
    "ReusedExchange",
    "Sort",
    "BatchEvalPython",
    "ArrowEvalPython",
    "Coalesce",
    "Scan",
)


def explain_text(df: DataFrame, mode: str = "formatted") -> str:
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        df.explain(mode=mode)
    return out.getvalue()


def operator_counts(plan: str) -> dict[str, int]:
    """Count operators in the tree part of a plan."""
    found: Counter[str] = Counter()
    for line in tree_lines(plan):
        name = re.sub(r"^[\s:+\-|*]*(\(\d+\)\s*)?", "", line)
        name = re.split(r"[\s(\[]", name, maxsplit=1)[0]
        name = name.removeprefix("Photon")
        if name == "ShuffleExchangeSink":  # Photon's name for the writing side of an exchange
            name = "Exchange"
        if name.endswith("Scan") or name == "Scan":
            name = "Scan"
        if name in OPERATORS:
            found[name] += 1
    return dict(sorted(found.items()))


def tree_lines(plan: str) -> list[str]:
    """The operator tree, without the per-operator details that follow it."""
    lines, executed = [], False
    for line in plan.splitlines():
        if re.match(r"^\(\d+\) ", line):  # details start here in formatted mode
            break
        if "== Final Plan ==" in line or "== Current Plan ==" in line:
            executed = True
        if executed and "== Initial Plan ==" in line:  # keep the plan that ran
            break
        lines.append(line)
    return lines


def normalise(plan: str) -> str:
    """Remove ids that differ between two otherwise identical plans."""
    plan = re.sub(r"#\d+L?", "#", plan)
    return re.sub(r"(plan_id|\[id)=#?\d+", r"\1=", plan)
