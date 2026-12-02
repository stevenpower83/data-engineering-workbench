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


_TIME = re.compile(r"^([01][0-9]|2[0-3]):[0-5][0-9]$")


@dataclass(frozen=True)
class Schedule:
    """When pl_run_feeds runs, and which feeds it runs (in order)."""

    enabled: bool
    times: tuple[str, ...]  # HH:MM, daily, in time_zone
    time_zone: str  # Windows time zone id, e.g. "AUS Eastern Standard Time"
    feeds: tuple[str, ...]


@dataclass(frozen=True)
class Alert:
    """Who is emailed when pl_run_feeds fails, through an Office 365 Outlook connection in Fabric."""

    emails: tuple[str, ...]
    outlook_connection: str  # Fabric connection id (created once in the Fabric UI)


@dataclass(frozen=True)
class Environment:
    name: str
    workspace: str
    capacity: str | None
    spark_size: str
    feeds: tuple[str, ...]
    dbt: dict | None = None  # optional dbt step: host, account_id, job_id, key_vault_uri, token_secret
    schedule: Schedule | None = None  # optional daily run of pl_run_feeds
    alert: Alert | None = None  # optional email when pl_run_feeds fails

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
    schedule = _parse_schedule(name, raw.get("schedule"), feeds)
    return Environment(
        name=name,
        workspace=str(workspace),
        capacity=raw.get("capacity") or None,
        spark_size=spark_size,
        feeds=feeds,
        dbt=dbt,
        schedule=schedule,
        alert=_parse_alert(name, raw.get("alert")),
    )


def _parse_alert(name: str, raw: dict | None) -> Alert | None:
    raw = raw or {}
    email, connection = str(raw.get("email") or "").strip(), str(raw.get("outlook_connection") or "").strip()
    if not email and not connection:
        return None  # values left unset: no alert
    emails = tuple(e.strip() for e in email.split(";") if e.strip())
    if not emails:
        raise ConfigError(f"{name}: alert.email needs one or more addresses separated by ';'")
    if not connection:
        raise ConfigError(f"{name}: alert.outlook_connection needs the Fabric connection id")
    return Alert(emails=emails, outlook_connection=connection)


def _parse_schedule(name: str, raw: dict | None, feeds: tuple[str, ...]) -> Schedule | None:
    if not raw:
        return None
    times = raw.get("daily_at") or []
    times = (times,) if isinstance(times, str) else tuple(str(t) for t in times)
    bad = [t for t in times if not _TIME.fullmatch(t)]
    if not times or bad:
        raise ConfigError(f"{name}: schedule.daily_at needs HH:MM times, got {bad or 'none'}")
    scheduled = tuple(raw.get("feeds") or ())
    unknown = [f for f in scheduled if f not in feeds]
    if not scheduled or unknown:
        raise ConfigError(f"{name}: schedule.feeds must list feeds deployed here; unknown: {unknown or 'none listed'}")
    return Schedule(
        enabled=bool(raw.get("enabled", True)),
        times=times,
        time_zone=str(raw.get("time_zone") or "UTC"),
        feeds=scheduled,
    )


def load_environment(name: str) -> Environment:
    path = ENVIRONMENTS / f"{name}.yml"
    if not path.exists():
        raise ConfigError(
            f"no environment file {path.relative_to(REPO)}; available: {', '.join(environment_names()) or 'none'}"
        )
    return parse_environment(name, path.read_text(encoding="utf-8"), {**read_dotenv(), **os.environ})
