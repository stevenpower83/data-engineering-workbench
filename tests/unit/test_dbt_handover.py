"""dbt Cloud client and platform config, against a local HTTP server standing in for dbt Cloud."""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from deploy.settings import parse_environment
from workbench.config import ConfigError, parse_platform
from workbench.dbt_cloud import ERROR, SUCCESS, DbtCloudClient, normalise_host

TOKEN = "dbtc_test_token"


@pytest.fixture(autouse=True)
def _no_waiting(monkeypatch):
    monkeypatch.setattr("workbench.dbt_cloud.time.sleep", lambda seconds: None)


def _dbt_server(final_status: int):
    """Minimal dbt Cloud API: trigger returns run 42; the first poll is running, then final_status."""
    polls = {"n": 0}

    class Handler(BaseHTTPRequestHandler):
        def _send(self, payload, code=200):
            body = json.dumps({"data": payload}).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            assert self.headers["Authorization"] == f"Token {TOKEN}"
            assert self.path == "/api/v2/accounts/7/jobs/99/run/"
            assert "cause" in json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            self._send({"id": 42})

        def do_GET(self):
            polls["n"] += 1
            status = 3 if polls["n"] == 1 else final_status
            self._send(
                {
                    "id": 42,
                    "status": status,
                    "status_humanized": {3: "Running", SUCCESS: "Success", ERROR: "Error"}[status],
                    "duration_humanized": "1 minute",
                    "href": "https://dbt.example/runs/42",
                    "run_steps": [
                        {
                            "name": "Invoke dbt with `dbt build`",
                            "status_humanized": "Success" if status != ERROR else "Error",
                        }
                    ],
                }
            )

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


@pytest.mark.parametrize("final, succeeded", [(SUCCESS, True), (ERROR, False)])
def test_run_job_reports_outcome(monkeypatch, final, succeeded):
    server = _dbt_server(final)
    try:
        client = DbtCloudClient(f"127.0.0.1:{server.server_port}", 7, TOKEN)
        monkeypatch.setattr("workbench.dbt_cloud.urllib.request.Request", _http_request)  # local server is plain HTTP
        result = client.run_job(99, cause="test", timeout_s=30)
        assert result.run_id == 42 and result.succeeded is succeeded
        assert result.steps[0]["name"].startswith("Invoke dbt")
    finally:
        server.shutdown()


_RealRequest = __import__("urllib.request", fromlist=["Request"]).Request


def _http_request(url, *args, **kwargs):
    return _RealRequest(url.replace("https://", "http://", 1), *args, **kwargs)


def test_host_normalisation():
    assert normalise_host("https://pm1.us1.dbt.com/") == "pm1.us1.dbt.com"
    assert normalise_host("pm1.us1.dbt.com") == "pm1.us1.dbt.com"


def test_platform_config_with_and_without_dbt():
    on = parse_platform(
        "environment: lab\ndbt: {host: h, account_id: '7', job_id: '99', "
        "key_vault_uri: 'https://v.vault.azure.net/', token_secret: s}\n"
    )
    assert on.dbt is not None and on.dbt.job_id == 99 and on.dbt.account_id == 7
    assert parse_platform("environment: test\ndbt: null\n").dbt is None
    with pytest.raises(ConfigError, match="job_id"):
        parse_platform("environment: lab\ndbt: {host: h, account_id: 7, key_vault_uri: v, token_secret: s}\n")


def test_environment_dbt_section_renders_platform_yaml():
    text = """
workspace: ws
feeds: [jaffle_orders]
dbt: {host: h, account_id: 7, job_id: 99, key_vault_uri: v, token_secret: s}
"""
    env = parse_environment("lab", text, {})
    rendered = parse_platform(env.platform_yaml())
    assert rendered.environment == "lab" and rendered.dbt is not None and rendered.dbt.job_id == 99
    with pytest.raises(ConfigError, match="missing"):
        parse_environment("lab", text.replace("job_id: 99, ", ""), {})


def test_dbt_step_is_optional_when_values_are_unset():
    text = """
workspace: ws
feeds: [jaffle_orders]
dbt:
  host: ${DBT_CLOUD_HOST:-}
  account_id: ${DBT_CLOUD_ACCOUNT_ID:-}
  job_id: ${DBT_CLOUD_PROD_JOB_ID:-}
  key_vault_uri: ${KEY_VAULT_URI:-}
  token_secret: dbt-cloud-api-token
"""
    env = parse_environment("lab", text, {})
    assert env.dbt is None
    assert parse_platform(env.platform_yaml()).dbt is None
