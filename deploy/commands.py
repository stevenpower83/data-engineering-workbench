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
RUN_FEEDS = "pl_run_feeds"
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
    if capacity is None and capacity_id and client.is_service_principal():
        # A service principal sees only capacities it has rights on; the workspace still has one.
        report(None, "capacity assigned (details not visible to this service principal)")
    else:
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
    skipped = user_bound_items(env, client.is_service_principal())
    print("  items")
    for name, item_type in _repo_items():
        action = "skip  " if name in skipped else "update" if (name, item_type) in existing else "create"
        print(f"    {action}  {name}.{item_type}")
    if env.schedule:
        sch = env.schedule
        state = "enabled" if sch.enabled else "disabled"
        print(f"  schedule    {RUN_FEEDS} daily at {', '.join(sch.times)} {sch.time_zone} ({state})")
        print(f"              feeds: {', '.join(sch.feeds)}")
    else:
        print("  schedule    none (pl_run_feeds runs on demand)")
    alert = env.alert
    print(f"  alert       {f'email {len(alert.emails)} recipient(s) when {RUN_FEEDS} fails' if alert else 'none'}")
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


def schedule_body(env: Environment, now: datetime | None = None) -> dict:
    """Fabric job scheduler payload for pl_run_feeds: daily at the configured local times."""
    assert env.schedule is not None
    start = (now or datetime.now(timezone.utc)).replace(microsecond=0)
    return {
        "enabled": env.schedule.enabled,
        "configuration": {
            "type": "Daily",
            "times": list(env.schedule.times),
            "localTimeZoneId": env.schedule.time_zone,
            "startDateTime": start.strftime("%Y-%m-%dT%H:%M:%S"),
            "endDateTime": (start + timedelta(days=365)).strftime("%Y-%m-%dT%H:%M:%S"),
        },
    }


def user_bound_items(env: Environment, service_principal: bool) -> tuple[str, ...]:
    """Items a service principal must leave alone, because they use a connection only a person can own.

    Fabric doesn't let an Office 365 Outlook connection be shared with a service principal, and a
    pipeline runs as whoever last published it. If CI republished pl_run_feeds, the failure alert
    would stop working. So with an alert configured, a service principal deploys everything except
    pl_run_feeds and its schedule; a person deploys those (`deploy` from a laptop).
    """
    return (RUN_FEEDS,) if service_principal and env.alert else ()


def _apply_schedule(client: FabricClient, workspace_id: str, env: Environment) -> None:
    pipeline_id = client.item_id(workspace_id, RUN_FEEDS, "DataPipeline")
    if pipeline_id is None:
        print(f"  {RUN_FEEDS} not deployed yet; schedule skipped")
        return
    if env.schedule is None:
        if any(s.get("enabled") for s in client.schedules(workspace_id, pipeline_id)):
            print(f"  warning: {RUN_FEEDS} has a schedule in Fabric but none in environments/{env.name}.yml")
        return
    action = client.put_schedule(workspace_id, pipeline_id, schedule_body(env))
    sch = env.schedule
    print(
        f"  schedule {action}: {RUN_FEEDS} daily at {', '.join(sch.times)} {sch.time_zone}"
        f" ({'enabled' if sch.enabled else 'disabled'}), feeds {', '.join(sch.feeds)}"
    )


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
    skipped = user_bound_items(env, client.is_service_principal())
    for name in skipped:
        print(f"  {name}: left as is (its failure alert uses an Outlook connection a service principal can't use;")
        print("    deploy it as a person, see docs/ci-cd.md#what-ci-leaves-to-a-person)")

    if getattr(args, "config_only", False):
        print(f"Uploading feed metadata and platform settings to '{env.workspace}' [{env.name}] (items unchanged)")
        _upload_feeds(env)
        if not skipped:
            _apply_schedule(client, workspace_id, env)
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
        ),
        item_name_exclude_regex=f"^({'|'.join(skipped)})$" if skipped else None,
    )
    _upload_feeds(env)
    if not skipped:
        _apply_schedule(client, workspace_id, env)
    print(f"deployed {revision} to '{env.workspace}'")
    return 0


# --- run -------------------------------------------------------------------------------------
def cmd_run(args: argparse.Namespace) -> int:
    env = load_environment(args.env)
    if args.feed is None:
        return _run_scheduled(env)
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


def _run_scheduled(env: Environment) -> int:
    """Run pl_run_feeds now: what the schedule does, on demand."""
    if env.schedule is None:
        print(f"no schedule in environments/{env.name}.yml; use --feed to run one feed")
        return 1
    client = FabricClient(_credential())
    workspace_id = client.workspace_id(env.workspace)
    pipeline_id = workspace_id and client.item_id(workspace_id, RUN_FEEDS, "DataPipeline")
    if not workspace_id or not pipeline_id:
        print(f"{RUN_FEEDS} not found in '{env.workspace}'; deploy first")
        return 1
    print(f"Running {RUN_FEEDS} in '{env.workspace}': {', '.join(env.schedule.feeds)} ...")
    job = client.run_pipeline(workspace_id, pipeline_id, {}, timeout_s=3 * 3600)
    _print_run(client, workspace_id, job)
    if job["status"] != "Completed":
        print(f"run failed: {(job.get('failureReason') or {}).get('message', '')[:400]}")
        return 1
    print("run outcome: completed")
    return 0


EVIDENCE_KEYS = (
    "batch_id",
    "outcome",
    "pending",
    "rows_in_batch",
    "total_rows",
    "distinct_keys",
    "null_keys",
    "batches",
    "target",
    "inserted",
    "updated",
    "unchanged",
    "stale",
    "superseded",
    "deleted",
    "removed",
    "quarantined",
    "window",
    "checkpoint",
    "checkpoint_advanced",
    "mismatches",
    "reason",
)
# The run's outcome is the ingestion outcome: Load bronze's when it ran, else Land batch's.
OUTCOME_ACTIVITIES = ("Load bronze", "Land batch")


def _print_run(client: FabricClient, workspace_id: str, job: dict, evidence: dict | None = None) -> str | None:
    """Print a pipeline run's activities and the evidence each notebook returned; return the outcome.

    Pass `evidence` to also collect each succeeded activity's exit value, keyed by activity name.
    """
    print(f"  run {job['status']:<10} {job.get('startTimeUtc', '')[:19]} -> {(job.get('endTimeUtc') or '')[:19]}")
    return _print_activities(client, workspace_id, job["id"], evidence=evidence)


def _print_activities(
    client: FabricClient, workspace_id: str, run_id: str, indent: str = "    ", evidence: dict | None = None
) -> str | None:
    now = datetime.now(timezone.utc)
    window = ((now - timedelta(days=7)).isoformat(), (now + timedelta(hours=1)).isoformat())
    outcomes: dict[str, str] = {}
    for activity in client.activity_runs(workspace_id, run_id, *window):
        seconds = (activity.get("durationInMs") or 0) / 1000
        output = activity.get("output") or {}
        child_run = output.get("pipelineRunId")
        if child_run:  # a pl_ingest_feed run started by pl_run_feeds: show that feed's steps
            feed = ((activity.get("input") or {}).get("parameters") or {}).get("feed", "?")
            print(f"{indent}- feed {feed:<16} {activity['status']:<10} {seconds:6.0f}s")
            _print_activities(client, workspace_id, child_run, indent + "    ")
            continue
        if activity["activityName"] == "Each feed":
            continue
        print(f"{indent}- {activity['activityName']:<20} {activity['status']:<10} {seconds:6.0f}s")
        exit_value = (output.get("result") or {}).get("exitValue")
        if exit_value and activity["status"] == "Succeeded":
            result = json.loads(exit_value)
            if evidence is not None:
                evidence[activity["activityName"]] = result
            if "outcome" in result:
                outcomes[activity["activityName"]] = result["outcome"]
            print(f"{indent}    {json.dumps({k: result[k] for k in EVIDENCE_KEYS if k in result})}")
        if activity["status"] == "Failed":
            print(f"{indent}    {(activity.get('error') or {}).get('message', '')[:400]}")
    return next((outcomes[name] for name in OUTCOME_ACTIVITIES if name in outcomes), None)


def run_record(client: FabricClient, workspace_id: str, job: dict) -> dict:
    """A pipeline run, its activities and their evidence as plain data: what `status --json` prints."""
    activities = _activity_records(client, workspace_id, job["id"])
    outcomes = {a["name"]: a["evidence"]["outcome"] for a in activities if "outcome" in (a.get("evidence") or {})}
    return {
        "id": job["id"],
        "status": job["status"],
        "start": job.get("startTimeUtc"),
        "end": job.get("endTimeUtc"),
        "outcome": next((outcomes[name] for name in OUTCOME_ACTIVITIES if name in outcomes), None),
        "failure": (job.get("failureReason") or {}).get("message"),
        "activities": activities,
    }


def _activity_records(client: FabricClient, workspace_id: str, run_id: str) -> list[dict]:
    now = datetime.now(timezone.utc)
    window = ((now - timedelta(days=7)).isoformat(), (now + timedelta(hours=1)).isoformat())
    records = []
    for activity in client.activity_runs(workspace_id, run_id, *window):
        output = activity.get("output") or {}
        record: dict = {
            "name": activity["activityName"],
            "status": activity["status"],
            "seconds": (activity.get("durationInMs") or 0) / 1000,
        }
        child_run = output.get("pipelineRunId")
        if child_run:  # a pl_ingest_feed run started by pl_run_feeds: nest that feed's steps
            record["feed"] = ((activity.get("input") or {}).get("parameters") or {}).get("feed")
            record["run_id"] = child_run
            record["activities"] = _activity_records(client, workspace_id, child_run)
        elif activity["activityName"] == "Each feed":
            continue
        else:
            exit_value = (output.get("result") or {}).get("exitValue")
            succeeded = activity["status"] == "Succeeded"
            record["evidence"] = json.loads(exit_value) if exit_value and succeeded else None
            record["error"] = (activity.get("error") or {}).get("message") if activity["status"] == "Failed" else None
        records.append(record)
    return records


# --- verify ----------------------------------------------------------------------------------
def cmd_verify(args: argparse.Namespace) -> int:
    """Run one feed end to end, then check the control tables and bronze agree with the run."""
    from deploy.verify import assess, read_facts

    env = load_environment(args.env)
    if args.feed not in env.feeds:
        print(f"feed '{args.feed}' is not deployed to '{env.name}' (feeds: {', '.join(env.feeds)})")
        return 1
    feed = parse_feed(render_feed(args.feed))
    credential = _credential()
    client = FabricClient(credential)
    workspace_id = client.workspace_id(env.workspace)
    pipeline_id = workspace_id and client.item_id(workspace_id, PIPELINE, "DataPipeline")
    if not workspace_id or not pipeline_id:
        print(f"{PIPELINE} not found in '{env.workspace}'; deploy first")
        return 1

    print(f"Verifying feed '{args.feed}' end to end in '{env.workspace}' ...")
    job = client.run_pipeline(workspace_id, pipeline_id, {"feed": args.feed})
    evidence: dict[str, dict] = {}
    outcome = _print_run(client, workspace_id, job, evidence)
    if job["status"] != "Completed":
        print(f"run failed: {(job.get('failureReason') or {}).get('message', '')[:400]}")
        return 1
    facts = read_facts(env.workspace, LAKEHOUSE, feed, job["id"], credential)
    print(f"  read back from OneLake: source check {[c['outcome'] for c in facts.checks]},")
    print(
        f"    batch {(facts.batch or {}).get('status')}, {facts.bronze_rows} bronze row(s) in the batch"
        + (f", {facts.current_rows} current row(s) for {facts.current_keys} key(s)" if feed.apply else "")
        + (f", stages {sorted((k, v['status']) for k, v in facts.stages.items())}" if facts.stages else "")
    )
    problems = assess(feed, evidence, facts, transform_configured=env.dbt is not None)
    for problem in problems:
        print(f"{FAIL} {problem}")
    if problems:
        return 1
    print(f"verified: run outcome '{outcome}', control tables and bronze agree")
    return 0


# --- status ----------------------------------------------------------------------------------
def cmd_status(args: argparse.Namespace) -> int:
    env = load_environment(args.env)
    client = FabricClient(_credential())
    workspace_id = client.workspace_id(env.workspace)
    if not workspace_id:
        print(f"workspace '{env.workspace}' not found; deploy first")
        return 1
    pipeline = RUN_FEEDS if args.scheduled else PIPELINE
    pipeline_id = client.item_id(workspace_id, pipeline, "DataPipeline")
    if not pipeline_id:
        print(f"{pipeline} not found in '{env.workspace}'; deploy first")
        return 1
    runs = client.job_runs(workspace_id, pipeline_id)[: args.last]
    if getattr(args, "json", False):
        report = {
            "environment": env.name,
            "workspace": env.workspace,
            "pipeline": pipeline,
            "runs": [run_record(client, workspace_id, job) for job in runs],
        }
        print(json.dumps(report, indent=2))
        return 0
    started_by = "scheduled or on-demand runs of all feeds" if args.scheduled else "single-feed runs"
    print(f"Last {len(runs)} run(s) of {pipeline} in '{env.workspace}' ({started_by})")
    for job in runs:
        _print_run(client, workspace_id, job)
    return 0
