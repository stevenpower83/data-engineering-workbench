"""Runs the deploy validator's offline rules as tests, so `pytest` enforces them too."""

import pytest

from deploy import validate


@pytest.mark.parametrize("check", validate.CHECKS, ids=lambda c: c.__name__)
def test_repository_rule(check):
    assert check() == []
