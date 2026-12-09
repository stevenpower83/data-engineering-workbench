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
    "Source -> landing for one feed. Identifies the batch from the source content. A batch that was\n"
    "already loaded is skipped, unless a later stage (apply, dbt) hasn't succeeded for it yet; then the\n"
    "result is `resume_downstream` and only those stages run again. Otherwise lands the file and a\n"
    "manifest under `Files/landing/` in lh_bronze. Every check is recorded in `ctl.source_check`.\n"
    "Logic lives in the `workbench` library (attached through env_workbench). Run by pl_ingest_feed.",
    'feed = "jaffle_orders"\npipeline_run_id = "manual"\n',
    "import json\n\n"
    "from workbench.notebook import platform, setup\n"
    "from workbench.runner import land_batch\n\n"
    "config, zone = setup(feed, pipeline_run_id)\n"
    "result = land_batch(spark, config, zone, pipeline_run_id, transform_configured=platform().dbt is not None)\n"
    'result["reconcile"] = config.patterns.reconcile is not None  # read by the pipeline step Reconcile configured\n'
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


TRANSFORM = notebook(
    "Transform dbt",
    "Hands over to dbt after a new batch reaches bronze: refreshes the lh_bronze SQL endpoint so dbt\n"
    "sees the new rows, then runs this environment's dbt Cloud job and waits for it. The job id and the\n"
    "Key Vault holding the dbt token come from `Files/config/platform.yml`. A failed dbt run fails this\n"
    "activity, so the pipeline run shows it. Each attempt is tracked in `ctl.stage_log`, so a failed\n"
    "dbt run is retried by the next pipeline run without extracting again. Run by pl_ingest_feed\n"
    "after Apply records.",
    'feed = "jaffle_orders"\nbatch_id = ""\npipeline_run_id = "manual"\n',
    "import json\n\n"
    "from workbench.notebook import platform\n"
    "from workbench.runner import transform_batch\n\n"
    "settings = platform()\n"
    "context = notebookutils.runtime.context\n"
    "result = transform_batch(\n"
    "    spark,\n"
    "    settings,\n"
    '    fabric_token=notebookutils.credentials.getToken("pbi"),\n'
    "    dbt_token=(notebookutils.credentials.getSecret(settings.dbt.key_vault_uri, settings.dbt.token_secret)\n"
    '               if settings.dbt else ""),\n'
    '    workspace_id=context["currentWorkspaceId"],\n'
    '    lakehouse_id=context["defaultLakehouseId"],\n'
    "    feed=feed,\n"
    "    batch_id=batch_id,\n"
    "    pipeline_run_id=pipeline_run_id,\n"
    ")\n"
    "print(json.dumps(result, indent=2, default=str))\n",
)

APPLY = notebook(
    "Apply records",
    "Bronze -> current-state target for one batch, when the feed has an `apply` section: checks the\n"
    "delivery against the matching contract (null keys and ambiguous duplicates are rejected), compares\n"
    "matched records and MERGEs inserts and changes. Records the counts in `ctl.stage_log`. Skipped for\n"
    "feeds without an apply section. Run by pl_ingest_feed after Load bronze (docs/patterns.md).",
    'feed = "jaffle_orders"\nbatch_id = ""\npipeline_run_id = "manual"\n',
    "import json\n\n"
    "from workbench.notebook import setup\n"
    "from workbench.runner import apply_batch\n\n"
    'if not batch_id:\n    raise ValueError("batch_id is required (normally passed by pl_ingest_feed)")\n'
    "config, zone = setup(feed, pipeline_run_id)\n"
    "result = apply_batch(spark, config, zone, batch_id, pipeline_run_id)\n"
    "print(json.dumps(result, indent=2, default=str))\n",
)

RECONCILE = notebook(
    "Reconcile",
    "Compares the source with the feed's apply target, when the feed has a `reconcile` section: the\n"
    "source's key set against the target's live keys, and/or row counts per period. Records findings in\n"
    "`ctl.reconciliation` and repair candidates in `ctl.repair_candidate`; never changes a target. Fails\n"
    "only with `reconcile.fail_on_mismatch`. Run by pl_ingest_feed after the batch stages (docs/patterns.md).",
    'feed = "jaffle_orders"\npipeline_run_id = "manual"\n',
    "import json\n\n"
    "from workbench.notebook import setup\n"
    "from workbench.runner import reconcile_feed\n\n"
    "config, _ = setup(feed, pipeline_run_id)\n"
    "result = reconcile_feed(spark, config, pipeline_run_id)\n"
    "print(json.dumps(result, indent=2, default=str))\n",
)

NOTEBOOKS = {
    "nb_land_batch": LAND,
    "nb_load_bronze": LOAD,
    "nb_apply_records": APPLY,
    "nb_transform_dbt": TRANSFORM,
    "nb_reconcile": RECONCILE,
}


def notebook_activity(
    name: str,
    item: str,
    description: str,
    parameters: dict,
    timeout: str,
    retry: int,
    depends_on: str | None = None,
) -> dict:
    return {
        "name": name,
        "type": "TridentNotebook",
        "dependsOn": [{"activity": depends_on, "dependencyConditions": ["Succeeded"]}] if depends_on else [],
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
        "description": "Ingest one feed: land the source batch, load it to bronze Delta, then run dbt. "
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
                        ),
                        # Retries are safe: replaying a batch changes nothing that's already applied.
                        notebook_activity(
                            "Apply records",
                            "nb_apply_records.Notebook",
                            "Bronze -> current-state target (match, compare, MERGE). Skips feeds without apply.",
                            {
                                "feed": "@pipeline().parameters.feed",
                                "batch_id": f"@{EXIT}.batch_id",
                                "pipeline_run_id": "@pipeline().RunId",
                            },
                            "0.01:00:00",
                            2,
                            depends_on="Load bronze",
                        ),
                        # No retry: a failed dbt run (e.g. a failing test) needs a fix, not a rerun.
                        notebook_activity(
                            "Transform dbt",
                            "nb_transform_dbt.Notebook",
                            "Refresh the SQL endpoint, then run the dbt job (build and test).",
                            {
                                "feed": "@pipeline().parameters.feed",
                                "batch_id": f"@{EXIT}.batch_id",
                                "pipeline_run_id": "@pipeline().RunId",
                            },
                            "0.01:30:00",
                            0,
                            depends_on="Apply records",
                        ),
                    ],
                    "ifFalseActivities": [],
                },
            },
            # Whether or not there was a new batch: reconciliation compares the source with the target
            # as it stands. Only for feeds with a reconcile section (Land batch reports it).
            {
                "name": "Reconcile configured",
                "type": "IfCondition",
                "dependsOn": [{"activity": "New batch to load", "dependencyConditions": ["Succeeded"]}],
                "typeProperties": {
                    "expression": {"value": f"@equals({EXIT}.reconcile, true)", "type": "Expression"},
                    "ifTrueActivities": [
                        notebook_activity(
                            "Reconcile",
                            "nb_reconcile.Notebook",
                            "Source vs target: key sets and period counts; records repair candidates.",
                            {"feed": "@pipeline().parameters.feed", "pipeline_run_id": "@pipeline().RunId"},
                            "0.00:30:00",
                            1,
                        ),
                    ],
                    "ifFalseActivities": [],
                },
            },
        ],
    }
}


# Runs a list of feeds one after another through pl_ingest_feed. This is the pipeline the
# schedule triggers (a schedule can't pass parameters, so the feed list is the parameter's
# default, rendered per environment by `deploy` from `schedule.feeds`).
RUN_FEEDS = {
    "properties": {
        "description": "Run every scheduled feed through pl_ingest_feed, one at a time. "
        "Triggered by the schedule; the feed list is rendered per environment at deploy time.",
        "concurrency": 1,
        "parameters": {"feeds": {"type": "array", "defaultValue": []}},
        "activities": [
            {
                "name": "Each feed",
                "type": "ForEach",
                "dependsOn": [],
                "typeProperties": {
                    # Sequential: feeds share bronze and the dbt job. A failed feed doesn't stop
                    # the others; the loop (and so the run) still ends Failed.
                    "isSequential": True,
                    "items": {"value": "@pipeline().parameters.feeds", "type": "Expression"},
                    "activities": [
                        {
                            "name": "Ingest feed",
                            "type": "ExecutePipeline",
                            "dependsOn": [],
                            "policy": {"secureInput": False},
                            "typeProperties": {
                                "pipeline": {
                                    "referenceName": logical_id("pl_ingest_feed.DataPipeline"),
                                    "type": "PipelineReference",
                                },
                                "waitOnCompletion": True,
                                "parameters": {"feed": {"value": "@item()", "type": "Expression"}},
                            },
                        }
                    ],
                },
            }
        ],
    }
}

PIPELINES = {"pl_ingest_feed": PIPELINE, "pl_run_feeds": RUN_FEEDS}


def write(path: Path, content: dict) -> None:
    path.write_text(json.dumps(content, indent=4) + "\n", encoding="utf-8")


if __name__ == "__main__":
    for name, content in NOTEBOOKS.items():
        write(HERE / f"{name}.Notebook" / "notebook-content.ipynb", content)
    for name, content in PIPELINES.items():
        write(HERE / f"{name}.DataPipeline" / "pipeline-content.json", content)
    print("generated notebook and pipeline definitions")
