"""Lab configuration."""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True)
class Sizes:
    transactions: int
    accounts: int
    merchants: int
    small_files: int

    def __post_init__(self) -> None:
        if min(self.transactions, self.accounts, self.merchants) < 100:
            raise ValueError("transactions, accounts and merchants must each be at least 100")
        if self.small_files < 2:
            raise ValueError("small_files must be at least 2")


@dataclass(frozen=True)
class LabConfig:
    catalog: str | None
    schema: str
    profile: str
    seed: int
    warmups: int
    repetitions: int
    hot_account_share: float
    duplicate_every: int
    sizes: Sizes

    def __post_init__(self) -> None:
        for name in filter(None, (self.catalog, self.schema)):
            if not _IDENTIFIER.match(name):
                raise ValueError(f"Unsafe identifier: {name!r}")
        if not 0 < self.hot_account_share < 1:
            raise ValueError("hot_account_share must be between 0 and 1")
        if self.repetitions < 1 or self.warmups < 0:
            raise ValueError("repetitions must be at least 1 and warmups at least 0")
        if self.duplicate_every < 2:
            raise ValueError("duplicate_every must be at least 2")

    @property
    def namespace(self) -> str:
        return f"{self.catalog}.{self.schema}" if self.catalog else self.schema

    def table(self, name: str) -> str:
        return f"{self.namespace}.{name}"

    def with_overrides(self, **changes) -> LabConfig:
        return replace(self, **changes)


def load_config(path: str | Path | None = None, profile: str | None = None, **overrides) -> LabConfig:
    raw = yaml.safe_load(Path(path or ROOT / "conf" / "lab.yml").read_text())
    profiles = raw.pop("profiles")
    raw["profile"] = profile or raw["profile"]
    if raw["profile"] not in profiles:
        raise ValueError(f"Unknown profile {raw['profile']!r}. Choose from {sorted(profiles)}")
    raw.update(overrides)
    return LabConfig(sizes=Sizes(**profiles[raw["profile"]]), **raw)
