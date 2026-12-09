"""Feed metadata: one YAML file per feed, validated before any work starts.

Every field is read by code. `${NAME}` placeholders are resolved from the environment
so the same feed file works against a mock source and a real one.
"""

from __future__ import annotations

import os
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from workbench.extract import EXTRACTORS
from workbench.patterns import EXTRACT_MODES as EXTRACT_MODES
from workbench.patterns import PatternError, RecordPatterns, parse_patterns

# ${NAME} is required; ${NAME:-default} falls back to `default` (shell syntax).
_PLACEHOLDER = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

SOURCE_TYPES = tuple(EXTRACTORS)
FILE_FORMATS = ("parquet", "csv", "json")
# Bronze strategy names. The registry itself lives in workbench.strategies (Spark side);
# tests/unit/test_contracts.py fails if the two lists differ.
STRATEGIES = ("append_batch",)


class ConfigError(ValueError):
    """A feed file is missing a field, has an invalid value or an unresolved placeholder."""


@dataclass(frozen=True)
class SourceConfig:
    type: str
    uri: str
    format: str


@dataclass(frozen=True)
class BronzeConfig:
    table: str  # schema.table in the bronze lakehouse
    strategy: str
    key: tuple[str, ...] = field(default_factory=tuple)

    @property
    def schema(self) -> str:
        return self.table.split(".")[0]


@dataclass(frozen=True)
class FeedConfig:
    name: str
    system: str  # source system; groups landing folders and bronze schemas
    source: SourceConfig
    bronze: BronzeConfig
    # source.contract, extract, match, compare and apply (workbench.patterns). The default is
    # the original behaviour: snapshot extraction, bronze append only, no current-state target.
    patterns: RecordPatterns = field(default_factory=RecordPatterns)

    @property
    def apply(self):
        return self.patterns.apply


def _strings(node: Any) -> Iterator[str]:
    if isinstance(node, str):
        yield node
    elif isinstance(node, Mapping):
        for value in node.values():
            yield from _strings(value)
    elif isinstance(node, list):
        for value in node:
            yield from _strings(value)


def placeholder_names(text: str) -> set[str]:
    """Placeholder names used in a YAML document's values (comments are ignored)."""
    return {m.group(1) for s in _strings(yaml.safe_load(text)) for m in _PLACEHOLDER.finditer(s)}


def resolve_placeholders(text: str, env: Mapping[str, str]) -> str:
    missing = sorted({m.group(1) for m in _PLACEHOLDER.finditer(text) if m.group(1) not in env and m.group(2) is None})
    if missing:
        raise ConfigError(f"unresolved placeholders: {', '.join(missing)}")
    return _PLACEHOLDER.sub(lambda m: env.get(m.group(1), m.group(2) or ""), text)


def load_yaml(text: str, env: Mapping[str, str]) -> Any:
    """Parse YAML, then resolve ${NAME} placeholders in string values only (never in comments)."""
    raw = yaml.safe_load(text)
    missing = sorted(
        {
            m.group(1)
            for s in _strings(raw)
            for m in _PLACEHOLDER.finditer(s)
            if m.group(1) not in env and m.group(2) is None
        }
    )
    if missing:
        raise ConfigError(f"unresolved placeholders: {', '.join(missing)}")

    def resolve(node: Any) -> Any:
        if isinstance(node, str):
            return _PLACEHOLDER.sub(lambda m: env.get(m.group(1), m.group(2) or ""), node)
        if isinstance(node, Mapping):
            return {k: resolve(v) for k, v in node.items()}
        if isinstance(node, list):
            return [resolve(v) for v in node]
        return node

    return resolve(raw)


def _require(mapping: Mapping, key: str, where: str):
    if not isinstance(mapping, Mapping) or key not in mapping or mapping[key] in (None, ""):
        raise ConfigError(f"{where}.{key} is required")
    return mapping[key]


def _identifier(value: str, where: str) -> str:
    if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value):
        raise ConfigError(f"{where} must be a plain identifier, got {value!r}")
    return value


def _choice(value: str, allowed: tuple[str, ...], where: str) -> str:
    if value not in allowed:
        raise ConfigError(f"{where} must be one of {allowed}, got {value!r}")
    return value


def parse_feed(text: str, env: Mapping[str, str] | None = None) -> FeedConfig:
    raw = load_yaml(text, os.environ if env is None else env)
    if not isinstance(raw, Mapping):
        raise ConfigError("feed file must be a mapping")

    source = _require(raw, "source", "feed")
    bronze = _require(raw, "bronze", "feed")
    table = _require(bronze, "table", "bronze")
    parts = table.split(".") if isinstance(table, str) else []
    if len(parts) != 2:
        raise ConfigError(f"bronze.table must be schema.table, got {table!r}")
    for part in parts:
        _identifier(part, "bronze.table")
    key = bronze.get("key") or []
    if isinstance(key, str):
        key = [key]

    source_type = _choice(_require(source, "type", "source"), SOURCE_TYPES, "source.type")
    try:
        patterns = parse_patterns(source, raw)
    except PatternError as exc:
        raise ConfigError(str(exc)) from None
    supported = getattr(EXTRACTORS[source_type], "extract_modes", ("snapshot",))
    if patterns.extract.mode not in supported:
        raise ConfigError(f"extract.mode {patterns.extract.mode!r} isn't supported by source type {source_type!r}")
    if (
        patterns.apply
        and patterns.apply.deletes == "missing_keys"
        and not getattr(EXTRACTORS[source_type], "consistent_snapshot", False)
    ):
        raise ConfigError(
            f"apply.deletes: missing_keys needs a consistent snapshot, and a {source_type!r} delivery isn't one "
            "(docs/patterns.md#source-contract-what-the-source-promises)"
        )
    reconcile = patterns.reconcile
    if reconcile:
        can = getattr(EXTRACTORS[source_type], "reconcile_modes", ())
        wanted = (("keys",) if reconcile.keys else ()) + (("ranges",) if reconcile.ranges else ())
        unsupported = [w for w in wanted if w not in can]
        if unsupported:
            raise ConfigError(f"reconcile {unsupported} isn't supported by source type {source_type!r}")
    if patterns.apply and patterns.apply.table.lower() == table.lower():
        raise ConfigError("apply.table must differ from bronze.table: bronze keeps every delivery unchanged")

    return FeedConfig(
        name=_identifier(_require(raw, "name", "feed"), "feed.name"),
        system=_identifier(_require(raw, "system", "feed"), "feed.system"),
        source=SourceConfig(
            type=source_type,
            uri=_require(source, "uri", "source"),
            format=_choice(_require(source, "format", "source"), FILE_FORMATS, "source.format"),
        ),
        bronze=BronzeConfig(
            table=table,
            strategy=_choice(_require(bronze, "strategy", "bronze"), STRATEGIES, "bronze.strategy"),
            key=tuple(_identifier(k, "bronze.key") for k in key),
        ),
        patterns=patterns,
    )


def load_feed(path: str | Path, env: Mapping[str, str] | None = None) -> FeedConfig:
    return parse_feed(Path(path).read_text(encoding="utf-8"), env)


@dataclass(frozen=True)
class DbtJobConfig:
    host: str
    account_id: int
    job_id: int
    key_vault_uri: str  # where the dbt Cloud service token is stored
    token_secret: str  # secret name in that vault


@dataclass(frozen=True)
class PlatformConfig:
    """Per-environment runtime settings, rendered by `deploy` into Files/config/platform.yml."""

    environment: str
    dbt: DbtJobConfig | None  # None: this environment has no dbt step


def parse_platform(text: str) -> PlatformConfig:
    raw = yaml.safe_load(text) or {}
    dbt = raw.get("dbt")
    return PlatformConfig(
        environment=str(_require(raw, "environment", "platform")),
        dbt=DbtJobConfig(
            host=str(_require(dbt, "host", "dbt")),
            account_id=int(_require(dbt, "account_id", "dbt")),
            job_id=int(_require(dbt, "job_id", "dbt")),
            key_vault_uri=str(_require(dbt, "key_vault_uri", "dbt")),
            token_secret=str(_require(dbt, "token_secret", "dbt")),
        )
        if dbt
        else None,
    )


def load_platform(path: str | Path) -> PlatformConfig:
    return parse_platform(Path(path).read_text(encoding="utf-8"))
