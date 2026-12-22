"""Contracts every registered source type and bronze strategy must meet.

Adding an extractor or strategy without meeting these fails CI (see docs/extending.md).
"""

import inspect
import json

import pytest

from deploy.validate import FEED_SCHEMA
from workbench import config, patterns
from workbench.extract import EXTRACTORS
from workbench.extract.window import KINDS, PERIODS
from workbench.strategies import STRATEGIES, BronzeStrategy


def test_config_and_strategy_registry_agree():
    assert set(config.STRATEGIES) == set(STRATEGIES)


def test_config_source_types_come_from_the_extractor_registry():
    assert set(config.SOURCE_TYPES) == set(EXTRACTORS)


@pytest.mark.parametrize("name, cls", sorted(STRATEGIES.items()))
def test_strategy_contract(name, cls):
    assert issubclass(cls, BronzeStrategy)
    assert cls.name == name, "registry key must equal the strategy's name"
    assert inspect.getdoc(cls), "strategies document when to use them"
    params = list(inspect.signature(cls.write).parameters)
    assert params == ["self", "spark", "df", "table", "batch_id"], "shared write() signature"


@pytest.mark.parametrize("name, cls", sorted(EXTRACTORS.items()))
def test_extractor_contract(name, cls):
    for method in ("fingerprint", "land"):
        assert callable(getattr(cls, method, None)), f"{cls.__name__} must implement {method}()"
    assert inspect.getdoc(cls), "extractors document what they read"
    assert set(cls.extract_modes) <= set(config.EXTRACT_MODES), "extract modes must be implemented ones"
    assert isinstance(cls.consistent_snapshot, bool), "extractors declare whether a delivery is consistent"
    assert set(cls.reconcile_modes) <= {"keys", "ranges"}, "reconcile modes: keys and/or ranges"


def test_strategies_reject_unexpected_batch_ids():
    with pytest.raises(ValueError):
        BronzeStrategy._check_batch_id("x'; DROP TABLE t; --")


def test_feed_schema_allows_exactly_the_implemented_values():
    props = json.loads(FEED_SCHEMA.read_text(encoding="utf-8"))["properties"]
    source, contract = props["source"]["properties"], props["source"]["properties"]["contract"]["properties"]
    extract, ranges = props["extract"]["properties"], props["reconcile"]["properties"]["ranges"]["properties"]
    match, compare, apply = (props[s]["properties"] for s in ("match", "compare", "apply"))
    pairs = {
        "source.type": (source["type"]["enum"], config.SOURCE_TYPES),
        "source.format": (source["format"]["enum"], config.FILE_FORMATS),
        "source.contract.delivery": (contract["delivery"]["enum"], patterns.DELIVERIES),
        "source.contract.deletes": (contract["deletes"]["enum"], patterns.SOURCE_DELETES),
        "bronze.strategy": (props["bronze"]["properties"]["strategy"]["enum"], config.STRATEGIES),
        "extract.mode": (extract["mode"]["enum"], patterns.EXTRACT_MODES),
        "extract.type": (extract["type"]["enum"], KINDS),
        "match.duplicates": (match["duplicates"]["enum"], patterns.DUPLICATE_POLICIES),
        "match.on_reject": (match["on_reject"]["enum"], patterns.REJECT_POLICIES),
        "compare.mode": (compare["mode"]["enum"], patterns.COMPARE_MODES),
        "compare.on_spec_change": (compare["on_spec_change"]["enum"], patterns.SPEC_CHANGE_POLICIES),
        "apply.mode": (apply["mode"]["enum"], patterns.APPLY_MODES),
        "apply.deletes": (apply["deletes"]["enum"], patterns.APPLY_DELETES),
        "reconcile.ranges.type": (ranges["type"]["enum"], KINDS),
        "reconcile.ranges.every": (ranges["every"]["oneOf"][0]["enum"], PERIODS),
    }
    for where, (schema, code) in pairs.items():
        assert set(schema) == set(code), f"feeds/feed.schema.json {where} differs from the code"
