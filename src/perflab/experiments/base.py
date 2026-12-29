"""What an experiment is."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession

from ..config import LabConfig

ROLES = ("baseline", "alternative", "optimized")


@dataclass(frozen=True)
class Variant:
    """One way of writing the query. `build` returns a DataFrame with a small, comparable result."""

    name: str
    role: str
    build: Callable[[SparkSession, LabConfig], DataFrame]
    summary: str


@dataclass(frozen=True)
class Experiment:
    name: str
    title: str
    question: str
    variants: tuple[Variant, ...]
    control: bool = False  # a control is expected to show no difference

    def __post_init__(self) -> None:
        roles = [v.role for v in self.variants]
        if set(roles) - set(ROLES):
            raise ValueError(f"{self.name}: unknown role in {roles}")
        if roles.count("baseline") != 1 or roles.count("optimized") != 1:
            raise ValueError(f"{self.name}: needs exactly one baseline and one optimized variant")
        if len({v.name for v in self.variants}) != len(self.variants):
            raise ValueError(f"{self.name}: variant names must be unique")

    def by_role(self, role: str) -> Variant:
        return next(v for v in self.variants if v.role == role)
