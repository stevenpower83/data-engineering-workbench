"""Runs the deploy validator's offline rules as tests, so `pytest` enforces them too."""

import pytest

from deploy import validate


@pytest.mark.parametrize("check", validate.CHECKS, ids=lambda c: c.__name__)
def test_repository_rule(check):
    assert check() == []


@pytest.mark.parametrize(
    "name, ok", [("Load bronze", True), ("Transform dbt", True), ("Reconcile?", False), ("Transform (dbt)", False)]
)
def test_activity_names_fabric_rejects_are_caught(name, ok):
    activity = {"name": name, "type": "TridentNotebook", "typeProperties": {}}
    assert validate._activity_names({"properties": {"activities": [activity]}}) == [name]
    assert bool(validate.ACTIVITY_NAME.fullmatch(name)) is ok
