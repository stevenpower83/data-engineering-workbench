"""Deployment targets: one YAML file per environment in environments/.

`${NAME}` values come from the process environment or a local, gitignored `.env` file
(see .env.example), so committed files never hold tenant-specific values.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

from workbench.config import ConfigError, load_yaml

REPO = Path(__file__).resolve().parents[1]
ENVIRONMENTS = REPO / "environments"
FEEDS = REPO / "feeds"
FABRIC = REPO / "fabric"
_NAME = re.compile(r"^[a-z][a-z0-9_]*$")

# Spark sizing for env_workbench. `medium` matches Fabric starter pools (fast session start);
# `small` fits small capacities (F2-F8). Both cap executors low: ingestion batches are small,
# and two concurrent sessions must fit the capacity (see docs/operations.md, HTTP 430).
SPARK_SIZES: dict[str, dict] = {
    "small": {
        "driver_cores": 4,
        "driver_memory": "28g",
        "executor_cores": 4,
        "executor_memory": "28g",
        "max_executors": 1,
    },
    "medium": {
        "driver_cores": 8,
        "driver_memory": "56g",
        "executor_cores": 8,
        "executor_memory": "56g",
        "max_executors": 2,
    },
}
SPARK_RUNTIME = "2.0"
DBT_KEYS = ("host", "account_id", "job_id", "key_vault_uri", "token_secret")


@dataclass(frozen=True)
class Environment:
    name: str
    workspace: str
    capacity: str | None
    spark_size: str
    feeds: tuple[str, ...]
    dbt: dict | None = None  # optional dbt step: host, account_id, job_id, key_vault_uri, token_secret

    @property
    def parameter_key(self) -> str:
        return self.name.upper()

    def platform_yaml(self) -> str:
        """Runtime settings uploaded to lh_bronze Files/config/platform.yml (no secrets)."""
        return yaml.safe_dump({"environment": self.name, "dbt": self.dbt}, sort_keys=False)


def read_dotenv(path: Path = REPO / ".env") -> dict[str, str]:
    values: dict[str, str] = {}
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, _, value = line.partition("=")
                values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def environment_names() -> list[str]:
    return sorted(p.stem for p in ENVIRONMENTS.glob("*.yml"))


def parse_environment(name: str, text: str, env: dict[str, str]) -> Environment:
    raw = load_yaml(text, env) or {}
    if not _NAME.fullmatch(name):
        raise ConfigError(f"environment name must be lower_snake_case, got {name!r}")
    workspace = raw.get("workspace")
    if not workspace:
        raise ConfigError(f"{name}: workspace is required")
    spark_size = (raw.get("spark") or {}).get("size", "medium")
    if spark_size not in SPARK_SIZES:
        raise ConfigError(f"{name}: spark.size must be one of {sorted(SPARK_SIZES)}")
    feeds = tuple(raw.get("feeds") or ())
    missing = [f for f in feeds if not (FEEDS / f"{f}.yml").exists()]
    if not feeds or missing:
        raise ConfigError(f"{name}: feeds must list files in feeds/; missing: {missing or 'none listed'}")
    dbt = raw.get("dbt") or None
    if dbt is not None and not any(dbt.get(k) for k in DBT_KEYS if k != "token_secret"):
        dbt = None  # values left unset: ingestion only, no dbt step
    if dbt is not None:
        absent = [k for k in DBT_KEYS if not dbt.get(k)]
        if absent:
            raise ConfigError(f"{name}: dbt section is missing {absent}")
        dbt = {k: str(dbt[k]) for k in DBT_KEYS}
    return Environment(
        name=name,
        workspace=str(workspace),
        capacity=raw.get("capacity") or None,
        spark_size=spark_size,
        feeds=feeds,
        dbt=dbt,
    )


def load_environment(name: str) -> Environment:
    path = ENVIRONMENTS / f"{name}.yml"
    if not path.exists():
        raise ConfigError(
            f"no environment file {path.relative_to(REPO)}; available: {', '.join(environment_names()) or 'none'}"
        )
    return parse_environment(name, path.read_text(encoding="utf-8"), {**read_dotenv(), **os.environ})
