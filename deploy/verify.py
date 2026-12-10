"""Integration check: read back what one pipeline run wrote, independently of the notebooks.

The notebooks report evidence (row counts, outcomes) in their exit values. This module doesn't
take their word for it: it reads the control tables, the bronze table and the current-state
table straight from OneLake with delta-rs and checks that they agree with each other and with
what the run reported. `assess` is pure, so the rules are unit tested; `read_facts` does the I/O.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from workbench.config import FeedConfig

TABLE_URI = "abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{lakehouse}.Lakehouse/Tables/{schema}/{table}"
STORAGE_SCOPE = "https://storage.azure.com/.default"
CLASSIFIED = ("inserted", "updated", "unchanged", "stale", "superseded", "quarantined")


@dataclass(frozen=True)
class RunFacts:
    """What the lakehouse says about one pipeline run."""

    checks: list[dict]  # ctl.source_check rows written by this run
    batch: dict | None = None  # ctl.batch_log row for the run's batch
    stages: dict[str, dict] = field(default_factory=dict)  # ctl.stage_log rows for the batch, by stage
    bronze_rows: int = 0  # bronze rows carrying the batch id
    bronze_null_keys: int = 0  # of those, rows with a null business key
    current_rows: int | None = None  # current-state table (scd2: its current versions), when the feed has one
    current_keys: int | None = None
    current_null_keys: int | None = None


def assess(feed: FeedConfig, evidence: dict[str, dict], facts: RunFacts, *, transform_configured: bool) -> list[str]:
    """Problems found in a completed run; empty when the tables and the evidence agree."""
    if len(facts.checks) != 1:
        return [f"expected one ctl.source_check row for this run, found {len(facts.checks)}"]
    check = facts.checks[0]
    if check["outcome"] == "failed":
        return [f"ctl.source_check recorded a failed check: {check.get('error')}"]
    if check["outcome"] == "no_change" and not check["batch_id"]:
        return []  # a watermark with nothing after its checkpoint: no batch was read
    reported = (evidence.get("Land batch") or {}).get("batch_id")
    if reported and check["batch_id"] != reported:
        return [f"ctl.source_check has batch {check['batch_id']}, but Land batch reported {reported}"]
    batch = facts.batch
    if batch is None:
        return [f"no ctl.batch_log row for batch {check['batch_id']}"]

    problems = []
    if batch["status"] != "succeeded":
        problems.append(f"ctl.batch_log status is '{batch['status']}', expected 'succeeded'")
    if batch["bronze_table"] != feed.bronze.table:
        problems.append(f"ctl.batch_log names bronze table {batch['bronze_table']}, feed says {feed.bronze.table}")
    if not batch.get("rows_loaded"):
        problems.append("ctl.batch_log records no rows loaded")
    if facts.bronze_rows != batch.get("rows_loaded"):
        problems.append(
            f"{feed.bronze.table} holds {facts.bronze_rows} rows for the batch;"
            f" ctl.batch_log says {batch.get('rows_loaded')}"
        )
    load = evidence.get("Load bronze") or {}
    if "rows_in_batch" in load and load["rows_in_batch"] != facts.bronze_rows:
        problems.append(f"Load bronze reported {load['rows_in_batch']} rows; the table holds {facts.bronze_rows}")
    if feed.bronze.key and facts.bronze_null_keys:
        problems.append(f"{facts.bronze_null_keys} bronze row(s) in the batch have a null key")

    if feed.apply:
        apply = facts.stages.get("apply")
        if apply is None or apply["status"] != "succeeded":
            problems.append(f"apply stage is {apply['status'] if apply else 'missing'} in ctl.stage_log")
        if facts.current_rows != facts.current_keys:
            problems.append(
                f"{feed.apply.table} has {facts.current_rows} rows for {facts.current_keys} keys (expected one per key)"
            )
        if facts.current_null_keys:
            problems.append(f"{facts.current_null_keys} row(s) in {feed.apply.table} have a null key")
        applied = evidence.get("Apply records") or {}
        if "inserted" in applied and feed.apply.mode == "upsert":  # scd2 counts versions, not rows
            classified = sum(int(applied.get(name) or 0) for name in CLASSIFIED)
            if classified != facts.bronze_rows:
                problems.append(f"Apply records classified {classified} rows; the batch has {facts.bronze_rows}")

    if transform_configured:
        transform = facts.stages.get("transform")
        if transform is not None and transform["status"] != "succeeded":
            problems.append(f"transform stage is '{transform['status']}' in ctl.stage_log")
        if "Transform dbt" in evidence and transform is None:
            problems.append("Transform dbt ran, but ctl.stage_log has no transform row for the batch")
    return problems


# --- reading OneLake -------------------------------------------------------------------------
def read_facts(workspace: str, lakehouse: str, feed: FeedConfig, pipeline_run_id: str, credential: Any) -> RunFacts:
    """Read the rows one run touched. Only small control tables and the run's batch are scanned."""
    import pyarrow as pa
    import pyarrow.compute as pc
    from deltalake import DeltaTable

    token = credential.get_token(STORAGE_SCOPE).token
    options = {"bearer_token": token, "use_fabric_endpoint": "true"}

    def table(name: str, columns: list[str]):
        schema, tbl = name.split(".")
        uri = TABLE_URI.format(workspace=workspace, lakehouse=lakehouse, schema=schema, table=tbl)
        rows = DeltaTable(uri, storage_options=options).to_pyarrow_table(columns=columns, engine="datafusion")
        # The datafusion engine (needed for deletion vectors) returns string_view, which many
        # pyarrow compute kernels don't accept yet.
        return rows.cast(
            pa.schema([f.with_type(pa.string()) if pa.types.is_string_view(f.type) else f for f in rows.schema])
        )

    def where(rows, **equals):
        for column, value in equals.items():
            rows = rows.filter(pc.equal(rows[column], value))
        return rows

    checks = where(
        table("ctl.source_check", ["feed", "outcome", "batch_id", "pipeline_run_id", "error"]),
        pipeline_run_id=pipeline_run_id,
        feed=feed.name,
    ).to_pylist()
    if len(checks) != 1 or not checks[0]["batch_id"]:
        return RunFacts(checks=checks)
    batch_id = checks[0]["batch_id"]
    batches = where(
        table("ctl.batch_log", ["batch_id", "status", "bronze_table", "rows_loaded"]), batch_id=batch_id
    ).to_pylist()
    stages = {
        row["stage"]: row
        for row in where(table("ctl.stage_log", ["batch_id", "stage", "status"]), batch_id=batch_id).to_pylist()
    }
    keys = list(feed.bronze.key)
    bronze = where(table(feed.bronze.table, ["_batch_id", *keys]), _batch_id=batch_id)
    facts: dict[str, Any] = {
        "checks": checks,
        "batch": batches[0] if batches else None,
        "stages": stages,
        "bronze_rows": bronze.num_rows,
        "bronze_null_keys": _null_key_rows(bronze, keys),
    }
    match = feed.patterns.match
    if feed.apply and match:  # validation guarantees apply implies match
        match_keys = list(match.key_columns())
        if feed.apply.mode == "scd2":  # one current version per key
            current = table(feed.apply.table, [*match_keys, "_is_current"])
            current = current.filter(pc.equal(current["_is_current"], True)).select(match_keys)
        else:
            current = table(feed.apply.table, match_keys)
        facts["current_rows"] = current.num_rows
        facts["current_keys"] = current.group_by(match_keys).aggregate([]).num_rows
        facts["current_null_keys"] = _null_key_rows(current, match_keys)
    return RunFacts(**facts)


def _null_key_rows(rows, keys: list[str]) -> int:
    import pyarrow.compute as pc

    if not keys or rows.num_rows == 0:
        return 0
    mask = pc.is_null(rows[keys[0]])
    for key in keys[1:]:
        mask = pc.or_(mask, pc.is_null(rows[key]))
    return int(pc.sum(mask).as_py() or 0)
