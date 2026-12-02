"""The deploy CLI commands. `validate`, `doctor` and `plan` never change anything."""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
from datetime import datetime, timedelta, timezone

import tomllib

from deploy import validate as offline
from deploy.fabric_api import FabricClient, FabricError
from deploy.settings import FEEDS, REPO, Environment, load_environment, read_dotenv
from workbench.config import ConfigError, load_yaml, parse_feed

ITEM_TYPES = ["Lakehouse", "Warehouse", "Environment", "Notebook", "DataPipeline"]
PIPELINE = "pl_ingest_feed"
LAKEHOUSE = "lh_bronze"
ONELAKE = "https://onelake.dfs.fabric.microsoft.com"
OK, FAIL, WARN = "  [ok]  ", "  [FAIL]", "  [warn]"


def _credential():
    from azure.identity import AzureCliCredential

    return AzureCliCredential()


def _version() -> str:
    return tomllib.loads((REPO / "pyproject.toml").read_text(encoding="utf-8"))["project"]["version"]


def _git_revision() -> str:
    try:
        sha = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"], cwd=REPO, check=True, capture_output=True, text=True
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "status", "--porcelain"], cwd=REPO, check=True, capture_output=True, text=True
        ).stdout.strip()
        return f"{sha}{' (uncommitted changes)' if dirty else ''}"
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def _repo_items() -> list[tuple[str, str]]:
    return [tuple(f.name.rsplit(".", 1)) for f in offline.item_folders()]  # type: ignore[misc]


# --- validate --------------------------------------------------------------------------------
def cmd_validate(_: argparse.Namespace) -> int:
    problems = offline.run_all()
    for problem in problems:
        print(f"{FAIL} {problem}")
    print(f"{len(offline.CHECKS)} checks, {len(problems)} problem(s)")
    return 1 if problems else 0


# --- doctor ----------------------------------------------------------------------------------
def cmd_doctor(args: argparse.Namespace) -> int:
    print(f"Checking environment '{args.env}' (read-only)")
    failures = 0

    def report(ok: bool | None, message: str, hint: str = "") -> None:
        nonlocal failures
        failures += ok is False
        marker = OK if ok else WARN if ok is None else FAIL
        print(f"{marker} {message}" + (f"\n          -> {hint}" if hint and not ok else ""))

    report(shutil.which("uv") is not None, "uv is installed", "install uv: https://docs.astral.sh/uv/")
    problems = offline.run_all()
    report(
        not problems,
        f"repository rules ({len(problems)} problem(s))",
        "run `uv run python -m deploy validate` for details" if problems else "",
    )
    try:
        env = load_environment(args.env)
        report(True, f"environment file resolves: workspace '{env.workspace}', spark '{env.spark_size}'")
    except ConfigError as exc:
        report(False, f"environment file: {exc}", "copy .env.example to .env and fill in the values")
        return 1

    client = FabricClient(_credential())
    try:
        workspace_id = client.workspace_id(env.workspace)
        report(True, "signed in to Fabric (Azure CLI credential)")
    except Exception as exc:
        report(False, f"Fabric sign-in: {exc}", "run `az login` with an account in the Fabric tenant")
        return 1
    if workspace_id is None:
        report(
            False,
            f"workspace '{env.workspace}' not found",
            f"create it with `uv run python -m deploy bootstrap --env {env.name}` or in the portal",
        )
        return 1
    report(True, f"workspace '{env.workspace}' exists")

    workspace = client.workspace(workspace_id)
    capacity_id = workspace.get("capacityId")
    capacity = next((c for c in client.capacities() if c["id"] == capacity_id), None)
    report(
        capacity is not None and capacity.get("state") == "Active",
        f"capacity assigned and active ({capacity['sku'] if capacity else 'none'})",
        "assign a Fabric (or trial) capacity to the workspace",
    )
    try:
        items = client.items(workspace_id)
        report(True, f"can list workspace items ({len(items)} present)")
    except FabricError as exc:
        report(False, f"cannot list items: {exc}", "you need Contributor or higher on the workspace")
        return 1
    try:
        hc = client.spark_settings(workspace_id).get("highConcurrency", {})
        report(
            True if hc.get("notebookPipelineRunEnabled") else None,
            "high concurrency for pipeline notebooks "
            + ("enabled" if hc.get("notebookPipelineRunEnabled") else "disabled (deploy enables it)"),
        )
    except FabricError as exc:
        report(None, f"could not read Spark settings: {exc}")
    print("doctor: " + ("all checks passed" if not failures else f"{failures} check(s) failed"))
    return 1 if failures else 0


# --- plan ------------------------------------------------------------------------------------
def cmd_plan(args: argparse.Namespace) -> int:
    env = load_environment(args.env)
    client = FabricClient(_credential())
    workspace_id = client.workspace_id(env.workspace)
    existing = {(i["displayName"], i["type"]) for i in client.items(workspace_id)} if workspace_id else set()
    print(f"Deployment plan for '{env.name}' (read-only)")
    print(f"  workspace   {env.workspace}" + ("" if workspace_id else "  (missing: run bootstrap)"))
    print(f"  library     de-workbench {_version()} from {_git_revision()}")
    print(f"  spark       {env.spark_size}")
    print("  items")
    for name, item_type in _repo_items():
        print(f"    {'update' if (name, item_type) in existing else 'create'}  {name}.{item_type}")
    print("  feed metadata -> lh_bronze Files/config/feeds/")
    for feed in env.feeds:
        print(f"    upload  {feed}.yml")
    return 0


# --- bootstrap -------------------------------------------------------------------------------
def cmd_bootstrap(args: argparse.Namespace) -> int:
    env = load_environment(args.env)
    client = FabricClient(_credential())
    workspace_id = client.workspace_id(env.workspace)
    if workspace_id:
        print(f"workspace '{env.workspace}' already exists")
    else:
        if not env.capacity:
            print("set `capacity` in the environment file (or FABRIC_CAPACITY) to create the workspace")
            return 1
        match = [c for c in client.capacities() if c["displayName"] == env.capacity]
        if not match:
            print(f"capacity '{env.capacity}' not found or not accessible")
            return 1
        workspace_id = client.create_workspace(env.workspace, match[0]["id"])
        print(f"created workspace '{env.workspace}' on capacity '{env.capacity}'")
    client.enable_pipeline_high_concurrency(workspace_id)
    print("enabled high concurrency for pipeline notebooks")
    return 0


# --- deploy ----------------------------------------------------------------------------------
def render_feed(feed: str) -> str:
    """The feed file with ${NAME} placeholders resolved from .env and the shell, validated.

    Placeholders are resolved at deploy time, so Fabric receives concrete feed files and a
    value can change (e.g. DRILL_ORDERS_URI) with `deploy --config-only`. Feed values aren't secrets.
    """
    import os

    import yaml

    text = (FEEDS / f"{feed}.yml").read_text(encoding="utf-8")
    values = {**read_dotenv(), **os.environ}
    parse_feed(text, env=values)  # fail before upload if the feed is invalid
    rendered = load_yaml(text, values)
    return f"# Rendered by deploy from feeds/{feed}.yml\n" + yaml.safe_dump(rendered, sort_keys=False)


def _upload_feeds(env: Environment) -> None:
    """Upload feed metadata and the environment's runtime settings to lh_bronze Files/config/."""
    from azure.storage.filedatalake import DataLakeServiceClient

    filesystem = DataLakeServiceClient(ONELAKE, credential=_credential()).get_file_system_client(env.workspace)
    uploads = {f"feeds/{feed}.yml": render_feed(feed).encode() for feed in env.feeds}
    uploads["platform.yml"] = env.platform_yaml().encode()
    for relative, content in uploads.items():
        target = f"{LAKEHOUSE}.Lakehouse/Files/config/{relative}"
        filesystem.get_file_client(target).upload_data(content, overwrite=True)
        print(f"  uploaded {target}")


def cmd_deploy(args: argparse.Namespace) -> int:
    from fabric_cicd import FabricWorkspace, publish_all_items

    from deploy.render import render

    problems = offline.run_all()
    if problems:
        print("repository rules failed; run `uv run python -m deploy validate`")
        return 1
    env = load_environment(args.env)
    credential = _credential()
    client = FabricClient(credential)
    workspace_id = client.workspace_id(env.workspace)
    if workspace_id is None:
        print(f"workspace '{env.workspace}' not found; run `uv run python -m deploy bootstrap --env {env.name}`")
        return 1

    if getattr(args, "config_only", False):
        print(f"Uploading feed metadata and platform settings to '{env.workspace}' [{env.name}] (items unchanged)")
        _upload_feeds(env)
        return 0

    revision = _git_revision()
    print(f"Deploying de-workbench {_version()} ({revision}) to '{env.workspace}' [{env.name}]")
    build = render(env)
    print(f"  rendered {build.root.relative_to(REPO)} with {build.wheel.name}")
    client.enable_pipeline_high_concurrency(workspace_id)
    publish_all_items(
        FabricWorkspace(
            workspace_id=workspace_id,
            environment=env.parameter_key,
            repository_directory=str(build.fabric),
            item_type_in_scope=ITEM_TYPES,
            token_credential=credential,
        )
    )
    _upload_feeds(env)
    print(f"deployed {revision} to '{env.workspace}'")
    return 0


# --- run -------------------------------------------------------------------------------------
def cmd_run(args: argparse.Namespace) -> int:
    env = load_environment(args.env)
    if args.feed not in env.feeds:
        print(f"feed '{args.feed}' is not deployed to '{env.name}' (feeds: {', '.join(env.feeds)})")
        return 1
    client = FabricClient(_credential())
    workspace_id = client.workspace_id(env.workspace)
    pipeline_id = workspace_id and client.item_id(workspace_id, PIPELINE, "DataPipeline")
    if not workspace_id or not pipeline_id:
        print(f"{PIPELINE} not found in '{env.workspace}'; deploy first")
        return 1

    print(f"Running {PIPELINE} for feed '{args.feed}' in '{env.workspace}' ...")
    job = client.run_pipeline(workspace_id, pipeline_id, {"feed": args.feed})
    outcome = _print_run(client, workspace_id, job)
    if job["status"] != "Completed":
        print(f"run failed: {(job.get('failureReason') or {}).get('message', '')[:400]}")
        return 1
    if args.expect and outcome != args.expect:
        print(f"expected outcome '{args.expect}', got '{outcome}'")
        return 1
    print(f"run outcome: {outcome}")
    return 0


EVIDENCE_KEYS = ("batch_id", "outcome", "rows_in_batch", "total_rows", "distinct_keys", "null_keys", "batches")


def _print_run(client: FabricClient, workspace_id: str, job: dict) -> str | None:
    """Print a pipeline run's activities and the evidence each notebook returned; return the outcome."""
    print(f"  run {job['status']:<10} {job.get('startTimeUtc', '')[:19]} -> {(job.get('endTimeUtc') or '')[:19]}")
    now = datetime.now(timezone.utc)
    window = ((now - timedelta(days=7)).isoformat(), (now + timedelta(hours=1)).isoformat())
    outcome = None
    for activity in client.activity_runs(workspace_id, job["id"], *window):
        seconds = (activity.get("durationInMs") or 0) / 1000
        print(f"    - {activity['activityName']:<18} {activity['status']:<10} {seconds:6.0f}s")
        exit_value = ((activity.get("output") or {}).get("result") or {}).get("exitValue")
        if exit_value and activity["status"] == "Succeeded":
            result = json.loads(exit_value)
            outcome = result.get("outcome", outcome)
            print(f"        {json.dumps({k: result[k] for k in EVIDENCE_KEYS if k in result})}")
        if activity["status"] == "Failed":
            print(f"        {(activity.get('error') or {}).get('message', '')[:400]}")
    return outcome


# --- status ----------------------------------------------------------------------------------
def cmd_status(args: argparse.Namespace) -> int:
    env = load_environment(args.env)
    client = FabricClient(_credential())
    workspace_id = client.workspace_id(env.workspace)
    pipeline_id = workspace_id and client.item_id(workspace_id, PIPELINE, "DataPipeline")
    if not workspace_id or not pipeline_id:
        print(f"{PIPELINE} not found in '{env.workspace}'; deploy first")
        return 1
    runs = client.job_runs(workspace_id, pipeline_id)[: args.last]
    print(f"Last {len(runs)} run(s) of {PIPELINE} in '{env.workspace}'")
    for job in runs:
        _print_run(client, workspace_id, job)
    return 0
