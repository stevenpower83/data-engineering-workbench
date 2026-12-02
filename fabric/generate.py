"""Generate the notebook and pipeline definitions in this folder.

The definitions are committed (fabric-cicd deploys them as-is). This script is the
source for them, so a change is made once here and regenerated rather than edited by hand:

    uv run python fabric/generate.py

Placeholders (__WORKSPACE_ID__, __LH_BRONZE_ID__, __ENV_WORKBENCH_ID__) are resolved at deploy
time from parameter.yml; no tenant-specific values are committed.
"""

from __future__ import annotations

import json
from pathlib import Path

HERE = Path(__file__).parent
DEFAULT_WORKSPACE = "00000000-0000-0000-0000-000000000000"  # "same workspace" in pipelines
SESSION_TAG = "workbench_ingest"  # notebooks in one pipeline run share a Spark session


def logical_id(item: str) -> str:
    return json.loads((HERE / item / ".platform").read_text(encoding="utf-8"))["config"]["logicalId"]


def cell(source: str, *, tags: list[str] | None = None, markdown: bool = False) -> dict:
    lines = source.strip("\n").splitlines(keepends=True)
    if markdown:
        return {"cell_type": "markdown", "metadata": {}, "source": lines}
    metadata: dict = {"microsoft": {"language": "python", "language_group": "synapse_pyspark"}}
    if tags:
        metadata["tags"] = tags
    return {
        "cell_type": "code",
        "metadata": metadata,
        "source": lines,
        "outputs": [],
        "execution_count": None,
    }


def notebook(title: str, description: str, parameters: str, body: str) -> dict:
    return {
        "nbformat": 4,
        "nbformat_minor": 5,
        "metadata": {
            "dependencies": {
                "lakehouse": {
                    "default_lakehouse": "__LH_BRONZE_ID__",
                    "default_lakehouse_name": "lh_bronze",
                    "default_lakehouse_workspace_id": "__WORKSPACE_ID__",
                    "known_lakehouses": [{"id": "__LH_BRONZE_ID__"}],
                },
                "environment": {"environmentId": "__ENV_WORKBENCH_ID__", "workspaceId": "__WORKSPACE_ID__"},
            },
            "language_info": {"name": "python"},
            "kernel_info": {"name": "synapse_pyspark", "jupyter_kernel_name": None},
            "a365ComputeOptions": None,
            "sessionKeepAliveTimeout": 0,
        },
        "cells": [
            cell(f"# {title}\n{description}", markdown=True),
            cell(parameters, tags=["parameters"]),
            cell(body),
            cell("notebookutils.notebook.exit(json.dumps(result, default=str))"),
        ],
    }


LAND = notebook(
    "Land batch",
    "Source -> landing for one feed. Identifies the batch from the source content, skips it if it\n"
    "was already loaded, otherwise lands the file and a manifest under `Files/landing/` in lh_bronze.\n"
    "Logic lives in the `workbench` library (attached through env_workbench). Run by pl_ingest_feed.",
    'feed = "jaffle_orders"\npipeline_run_id = "manual"\n',
    "import json\n\n"
    "from workbench.notebook import setup\n"
    "from workbench.runner import land_batch\n\n"
    "config, zone = setup(feed, pipeline_run_id)\n"
    "result = land_batch(spark, config, zone, pipeline_run_id)\n"
    "print(json.dumps(result, indent=2, default=str))\n",
)

LOAD = notebook(
    "Load bronze",
    "Landing -> bronze for one landed batch: reads the landed file with Spark, adds audit columns,\n"
    "writes with the feed's bronze strategy (idempotent per batch), verifies row counts and marks the\n"
    "batch succeeded in `ctl.batch_log`. Run by pl_ingest_feed after Land batch.",
    'feed = "jaffle_orders"\nbatch_id = ""\npipeline_run_id = "manual"\n',
    "import json\n\n"
    "from workbench.notebook import setup\n"
    "from workbench.runner import load_bronze\n\n"
    'if not batch_id:\n    raise ValueError("batch_id is required (normally passed by pl_ingest_feed)")\n'
    "config, zone = setup(feed, pipeline_run_id)\n"
    "result = load_bronze(spark, config, zone, batch_id, pipeline_run_id)\n"
    "print(json.dumps(result, indent=2, default=str))\n",
)


def notebook_activity(name: str, item: str, description: str, parameters: dict, timeout: str, retry: int) -> dict:
    return {
        "name": name,
        "type": "TridentNotebook",
        "dependsOn": [],
        "description": description,
        "policy": {
            "timeout": timeout,
            "retry": retry,
            "retryIntervalInSeconds": 60,
            "secureOutput": False,
            "secureInput": False,
        },
        "typeProperties": {
            "notebookId": logical_id(item),
            "workspaceId": DEFAULT_WORKSPACE,
            "sessionTag": SESSION_TAG,
            "parameters": {
                k: {"value": {"value": v, "type": "Expression"}, "type": "string"} for k, v in parameters.items()
            },
        },
    }


EXIT = "json(activity('Land batch').output.result.exitValue)"
PIPELINE = {
    "properties": {
        "description": "Ingest one feed into bronze: land the source batch, then load it to Delta. "
        "Driven by feed metadata in lh_bronze Files/config/feeds/<feed>.yml.",
        "concurrency": 1,
        "parameters": {"feed": {"type": "string", "defaultValue": "jaffle_orders"}},
        "activities": [
            # Retries cover transient platform errors (e.g. capacity throttling); the steps are
            # idempotent, so a retry never duplicates data.
            notebook_activity(
                "Land batch",
                "nb_land_batch.Notebook",
                "Source -> landing. Skips content that is already loaded.",
                {"feed": "@pipeline().parameters.feed", "pipeline_run_id": "@pipeline().RunId"},
                "0.00:30:00",
                2,
            ),
            {
                "name": "New batch to load",
                "type": "IfCondition",
                "dependsOn": [{"activity": "Land batch", "dependencyConditions": ["Succeeded"]}],
                "typeProperties": {
                    "expression": {"value": f"@not(equals({EXIT}.outcome, 'skipped'))", "type": "Expression"},
                    "ifTrueActivities": [
                        notebook_activity(
                            "Load bronze",
                            "nb_load_bronze.Notebook",
                            "Landing -> bronze Delta, idempotent per batch.",
                            {
                                "feed": "@pipeline().parameters.feed",
                                "batch_id": f"@{EXIT}.batch_id",
                                "pipeline_run_id": "@pipeline().RunId",
                            },
                            "0.01:00:00",
                            2,
                        )
                    ],
                    "ifFalseActivities": [],
                },
            },
        ],
    }
}


def write(path: Path, content: dict) -> None:
    path.write_text(json.dumps(content, indent=4) + "\n", encoding="utf-8")


if __name__ == "__main__":
    write(HERE / "nb_land_batch.Notebook" / "notebook-content.ipynb", LAND)
    write(HERE / "nb_load_bronze.Notebook" / "notebook-content.ipynb", LOAD)
    write(HERE / "pl_ingest_feed.DataPipeline" / "pipeline-content.json", PIPELINE)
    print("generated notebook and pipeline definitions")
