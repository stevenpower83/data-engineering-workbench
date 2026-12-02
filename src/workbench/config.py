"""Feed metadata: one YAML file per feed, validated before any work starts.

Every field is read by code. `${NAME}` placeholders are resolved from the environment
so the same feed file works against a mock source and a real one.
"""
from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

import yaml

_PLACEHOLDER = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

SOURCE_TYPES = ("http_file",)
FILE_FORMATS = ("parquet", "csv", "json")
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
    table: str                      # schema.table in the bronze lakehouse
    strategy: str
    key: tuple[str, ...] = field(default_factory=tuple)

    @property
    def schema(self) -> str:
        return self.table.split(".")[0]


@dataclass(frozen=True)
class FeedConfig:
    name: str
    system: str                     # source system; groups landing folders and bronze schemas
    source: SourceConfig
    bronze: BronzeConfig


def resolve_placeholders(text: str, env: Mapping[str, str]) -> str:
    missing = sorted({m for m in _PLACEHOLDER.findall(text) if m not in env})
    if missing:
        raise ConfigError(f"unresolved placeholders: {', '.join(missing)}")
    return _PLACEHOLDER.sub(lambda m: env[m.group(1)], text)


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
    raw = yaml.safe_load(resolve_placeholders(text, os.environ if env is None else env))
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

    return FeedConfig(
        name=_identifier(_require(raw, "name", "feed"), "feed.name"),
        system=_identifier(_require(raw, "system", "feed"), "feed.system"),
        source=SourceConfig(
            type=_choice(_require(source, "type", "source"), SOURCE_TYPES, "source.type"),
            uri=_require(source, "uri", "source"),
            format=_choice(_require(source, "format", "source"), FILE_FORMATS, "source.format"),
        ),
        bronze=BronzeConfig(
            table=table,
            strategy=_choice(_require(bronze, "strategy", "bronze"), STRATEGIES, "bronze.strategy"),
            key=tuple(_identifier(k, "bronze.key") for k in key),
        ),
    )


def load_feed(path: str | Path, env: Mapping[str, str] | None = None) -> FeedConfig:
    return parse_feed(Path(path).read_text(encoding="utf-8"), env)
