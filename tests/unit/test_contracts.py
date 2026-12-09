"""Contracts every registered source type and bronze strategy must meet.

Adding an extractor or strategy without meeting these fails CI (see docs/extending.md).
"""

import inspect

import pytest

from workbench import config
from workbench.extract import EXTRACTORS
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
