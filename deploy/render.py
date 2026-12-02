"""Render a deployable build folder for one environment, like building a bundle.

    build/<env>/dist/de_workbench-<version>-py3-none-any.whl
    build/<env>/fabric/<items>               copied from fabric/
    build/<env>/fabric/env_workbench.Environment/Setting/Sparkcompute.yml   from spark.size
    build/<env>/fabric/env_workbench.Environment/Libraries/CustomLibraries/<wheel>
    build/<env>/fabric/parameter.yml         __ENVIRONMENT__ -> environment key

The source tree is never modified; fabric-cicd publishes from the build folder.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path

import yaml

from deploy.settings import FABRIC, REPO, SPARK_RUNTIME, SPARK_SIZES, Alert, Environment
from deploy.validate import item_folders

ENVIRONMENT_ITEM = "env_workbench.Environment"


@dataclass(frozen=True)
class Build:
    root: Path
    fabric: Path
    wheel: Path


def spark_compute(size: str) -> str:
    s = SPARK_SIZES[size]
    return yaml.safe_dump(
        {
            "enable_native_execution_engine": False,
            "driver_cores": s["driver_cores"],
            "driver_memory": s["driver_memory"],
            "executor_cores": s["executor_cores"],
            "executor_memory": s["executor_memory"],
            "dynamic_executor_allocation": {
                "enabled": True,
                "min_executors": 1,
                "max_executors": s["max_executors"],
            },
            "runtime_version": SPARK_RUNTIME,
        },
        sort_keys=False,
    )


def alert_activities(alert: Alert) -> list[dict]:
    """Email on failure, then fail the run.

    Fabric reports a run as Succeeded when a failure path handles the error, so the run would look
    green after the email went out. `Fail run` keeps it Failed, whether or not the email was sent.
    """
    return [
        {
            "name": "Alert on failure",
            "type": "Office365Email",
            "dependsOn": [{"activity": "Each feed", "dependencyConditions": ["Failed"]}],
            "policy": {"timeout": "0.00:10:00", "retry": 1, "retryIntervalInSeconds": 30},
            "typeProperties": {
                "to": ";".join(alert.emails),
                "subject": "Workbench run failed",
                "body": "<p>pl_run_feeds failed. Run ID: @{pipeline().RunId}</p>"
                "<p>Check: <code>python -m deploy status --scheduled</code></p>",
            },
            "externalReferences": {"connection": alert.outlook_connection},
        },
        {
            "name": "Fail run",
            "type": "Fail",
            "dependsOn": [{"activity": "Alert on failure", "dependencyConditions": ["Completed"]}],
            "typeProperties": {
                "message": "One or more feeds failed; see the Ingest feed runs.",
                "errorCode": "FeedsFailed",
            },
        },
    ]


def build_wheel(out_dir: Path) -> Path:
    shutil.rmtree(out_dir, ignore_errors=True)
    subprocess.run(
        ["uv", "build", "--wheel", "--out-dir", str(out_dir)],
        cwd=REPO,
        check=True,
        capture_output=True,
        text=True,
    )
    (wheel,) = out_dir.glob("de_workbench-*.whl")
    return wheel


def render(env: Environment) -> Build:
    root = REPO / "build" / env.name
    fabric = root / "fabric"
    shutil.rmtree(fabric, ignore_errors=True)
    fabric.mkdir(parents=True)
    for folder in item_folders(FABRIC):
        shutil.copytree(folder, fabric / folder.name, ignore=shutil.ignore_patterns("Libraries", "Setting"))
    (fabric / "parameter.yml").write_text(
        (FABRIC / "parameter.yml").read_text(encoding="utf-8").replace("__ENVIRONMENT__", env.parameter_key),
        encoding="utf-8",
    )

    # A schedule can't pass parameters, so the scheduled feed list becomes pl_run_feeds' default.
    run_feeds = fabric / "pl_run_feeds.DataPipeline" / "pipeline-content.json"
    content = json.loads(run_feeds.read_text(encoding="utf-8"))
    content["properties"]["parameters"]["feeds"]["defaultValue"] = list(env.schedule.feeds if env.schedule else ())
    if env.alert:
        content["properties"]["activities"] += alert_activities(env.alert)
    run_feeds.write_text(json.dumps(content, indent=4) + "\n", encoding="utf-8")

    settings = fabric / ENVIRONMENT_ITEM / "Setting"
    settings.mkdir(parents=True)
    (settings / "Sparkcompute.yml").write_text(spark_compute(env.spark_size), encoding="utf-8")

    wheel = build_wheel(root / "dist")
    libraries = fabric / ENVIRONMENT_ITEM / "Libraries" / "CustomLibraries"
    libraries.mkdir(parents=True)
    shutil.copy2(wheel, libraries / wheel.name)
    return Build(root=root, fabric=fabric, wheel=wheel)
