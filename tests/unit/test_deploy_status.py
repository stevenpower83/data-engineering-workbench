import json

import pytest

from deploy import __main__ as cli
from deploy import commands
from deploy.settings import parse_environment

ENV = parse_environment("lab", "workspace: ws-lab\nspark: {size: small}\nfeeds: [jaffle_orders]\n", {})


def exit_value(**result) -> dict:
    return {"result": {"exitValue": json.dumps(result)}}


RUNS = {
    "parent": [
        {"activityName": "Each feed", "status": "Succeeded", "durationInMs": 1000},
        {
            "activityName": "Ingest feed",
            "status": "Succeeded",
            "durationInMs": 90000,
            "input": {"parameters": {"feed": "jaffle_orders"}},
            "output": {"pipelineRunId": "child"},
        },
    ],
    "child": [
        {
            "activityName": "Land batch",
            "status": "Succeeded",
            "durationInMs": 30000,
            "output": exit_value(batch_id="b1", outcome="landed"),
        },
        {
            "activityName": "Load bronze",
            "status": "Succeeded",
            "durationInMs": 45000,
            "output": exit_value(batch_id="b1", outcome="loaded", rows_in_batch=99),
        },
        {"activityName": "Apply records", "status": "Failed", "error": {"message": "boom"}},
    ],
}


class FakeClient:
    """Answers the calls `status` makes: one scheduled run that started one feed's pipeline run."""

    def __init__(self, _credential):
        pass

    def workspace_id(self, name):
        return "ws-id" if name == "ws-lab" else None

    def item_id(self, workspace_id, name, item_type):
        return f"{name}-id"

    def job_runs(self, workspace_id, item_id):
        job = {"id": "parent", "status": "Failed", "startTimeUtc": "2026-12-01T00:00:00Z"}
        return [{**job, "endTimeUtc": "2026-12-01T00:02:00Z", "failureReason": {"message": "Apply failed"}}]

    def activity_runs(self, workspace_id, run_id, after, before):
        return RUNS[run_id]


@pytest.fixture
def status(monkeypatch, capsys):
    monkeypatch.setattr(commands, "load_environment", lambda name: ENV)
    monkeypatch.setattr(commands, "FabricClient", FakeClient)
    monkeypatch.setattr(commands, "_credential", lambda: None)

    def run(*args: str) -> tuple[int, str]:
        code = cli.main(["status", *args])
        return code, capsys.readouterr().out

    return run


def test_status_json_prints_runs_activities_and_evidence(status):
    code, out = status("--scheduled", "--json")
    report = json.loads(out)
    assert code == 0
    assert {k: report[k] for k in ("environment", "workspace", "pipeline")} == {
        "environment": "lab",
        "workspace": "ws-lab",
        "pipeline": "pl_run_feeds",
    }
    [run] = report["runs"]
    assert run["id"] == "parent" and run["status"] == "Failed" and run["failure"] == "Apply failed"
    assert run["start"] == "2026-12-01T00:00:00Z" and run["end"] == "2026-12-01T00:02:00Z"
    [feed] = run["activities"]  # "Each feed" is plumbing, left out
    assert feed == {**feed, "name": "Ingest feed", "feed": "jaffle_orders", "run_id": "child", "seconds": 90.0}
    land, load, apply = feed["activities"]
    assert land["evidence"] == {"batch_id": "b1", "outcome": "landed"} and land["error"] is None
    assert load["evidence"]["rows_in_batch"] == 99
    assert apply == {"name": "Apply records", "status": "Failed", "seconds": 0.0, "evidence": None, "error": "boom"}


def test_run_outcome_prefers_load_bronze():
    record = commands.run_record(FakeClient(None), "ws-id", {"id": "child", "status": "Completed"})
    assert record["outcome"] == "loaded" and record["failure"] is None


def test_status_without_json_still_prints_text(status):
    code, out = status("--scheduled")
    assert code == 0 and out.startswith("Last 1 run(s) of pl_run_feeds")
    assert "- feed jaffle_orders" in out and '"rows_in_batch": 99' in out
