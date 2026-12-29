"""The experiments. Each one answers the same question in two or more ways."""

from . import code_patterns, joins, partitions
from .base import Experiment, Variant

ALL: tuple[Experiment, ...] = (
    *joins.EXPERIMENTS,
    *partitions.EXPERIMENTS,
    *code_patterns.EXPERIMENTS,
)
BY_NAME = {e.name: e for e in ALL}

__all__ = ["ALL", "BY_NAME", "Experiment", "Variant"]
