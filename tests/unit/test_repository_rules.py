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


def test_diagrams_are_up_to_date_with_their_source():
    import importlib.util
    import sys
    from pathlib import Path

    spec = importlib.util.spec_from_file_location("diagrams", Path("docs/images/diagrams.py"))
    module = importlib.util.module_from_spec(spec)
    sys.modules["diagrams"] = module  # dataclasses look their module up
    spec.loader.exec_module(module)
    for name, draw in module.DIAGRAMS.items():
        committed = (module.HERE / name).read_text(encoding="utf-8")
        assert committed == draw(), f"docs/images/{name} is stale: run uv run python docs/images/diagrams.py"
