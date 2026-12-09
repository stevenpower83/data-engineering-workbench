"""Deploying as a service principal (CI) versus a person, and keeping tenant ids out of public logs."""

import base64
import json

import pytest

from deploy.commands import RUN_FEEDS, user_bound_items
from deploy.fabric_api import FabricClient, mask_ids, token_claims
from deploy.settings import parse_environment

ENV = """
workspace: ${WS}
feeds: [jaffle_orders]
alert:
  email: ${ALERT_EMAIL:-}
  outlook_connection: ${ALERT_CONN:-}
"""
ALERT = {"WS": "w", "ALERT_EMAIL": "a@example.com", "ALERT_CONN": "00000000-0000-0000-0000-000000000001"}


def _jwt(claims: dict) -> str:
    body = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    return f"header.{body}.signature"


class _Token:
    def __init__(self, token: str):
        self.token = token


class _Credential:
    def __init__(self, claims: dict):
        self.claims = claims

    def get_token(self, *_):
        return _Token(_jwt(self.claims))


@pytest.mark.parametrize(
    "claims, is_app",
    [
        ({"idtyp": "app", "roles": []}, True),
        ({"appid": "x"}, True),  # app-only tokens carry no delegated scopes
        ({"scp": "user_impersonation", "upn": "someone"}, False),
        ({"idtyp": "user", "scp": "Workspace.ReadWrite.All"}, False),
    ],
)
def test_service_principal_is_recognised_from_the_token(claims, is_app):
    assert FabricClient(_Credential(claims)).is_service_principal() is is_app


def test_an_unreadable_token_is_treated_as_a_service_principal():
    assert token_claims("not-a-jwt") == {}
    client = FabricClient(type("C", (), {"get_token": lambda *_: _Token("not-a-jwt")})())
    assert client.is_service_principal() is True


def test_a_service_principal_leaves_the_alerting_pipeline_alone():
    env = parse_environment("lab", ENV, ALERT)
    assert user_bound_items(env, service_principal=True) == (RUN_FEEDS,)
    assert user_bound_items(env, service_principal=False) == ()


def test_without_an_alert_a_service_principal_deploys_everything():
    env = parse_environment("lab", ENV, {"WS": "w"})
    assert env.alert is None
    assert user_bound_items(env, service_principal=True) == ()


def test_ids_are_masked_only_in_github_actions(monkeypatch):
    payload = {"value": [{"id": "ws-1", "displayName": "name", "capacityId": "cap-1"}], "nested": {"itemId": "i-1"}}
    lines: list[str] = []
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    mask_ids(payload, emit=lines.append)
    assert lines == []
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    mask_ids(payload, emit=lines.append)
    assert sorted(lines) == ["::add-mask::cap-1", "::add-mask::i-1", "::add-mask::ws-1"]
