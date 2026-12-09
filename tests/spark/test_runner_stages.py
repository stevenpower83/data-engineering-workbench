"""The runner's stages end to end on local Delta: land -> bronze -> apply, with control tables.

A fake extractor stands in for the source, so the tests can count extractions and change
deliveries between runs. Everything else (landing, manifests, ctl tables, bronze, apply) is real.
"""

import hashlib
import itertools
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from workbench import control, runner
from workbench.apply import RejectedDelivery
from workbench.config import parse_feed
from workbench.extract import LandedFile
from workbench.landing import LandingZone

_ids = itertools.count()


class FakeExtractor:
    """Serves whatever rows the test sets; counts fingerprint checks and landings."""

    extract_modes = ("snapshot",)
    consistent_snapshot = True

    def __init__(self):
        self.rows: list[dict] = []
        self.landings = 0

    def fingerprint(self) -> str:
        return "sha256:" + hashlib.sha256(json.dumps(self.rows, sort_keys=True).encode()).hexdigest()

    def land(self, folder: Path) -> LandedFile:
        self.landings += 1
        folder.mkdir(parents=True, exist_ok=True)
        target = folder / "customers.parquet"
        pq.write_table(pa.Table.from_pylist(self.rows), target)
        body = target.read_bytes()
        return LandedFile(target, target.name, len(body), hashlib.md5(body).hexdigest())


@pytest.fixture
def env(spark, tmp_path, monkeypatch):
    n = next(_ids)
    # Separate control tables per test, so tests don't see each other's batches.
    monkeypatch.setattr(control, "CONTROL_TABLE", f"ctl.batch_log_{n}")
    monkeypatch.setattr(control.BatchRegistry.__init__, "__defaults__", (f"ctl.batch_log_{n}",))
    monkeypatch.setattr(control.StageRegistry.__init__, "__defaults__", (f"ctl.stage_log_{n}",))
    monkeypatch.setattr(
        control.record_check,
        "__kwdefaults__",
        {"batch_id": None, "pending": None, "error": None, "table": f"ctl.source_check_{n}"},
    )
    extractor = FakeExtractor()
    monkeypatch.setattr(runner, "extractor_for", lambda source: extractor)
    feed = parse_feed(
        f"""
name: customers_{n}
system: crm
source: {{type: http_file, uri: "https://example.test/c.parquet", format: parquet}}
bronze: {{table: crm.customers_{n}, strategy: append_batch, key: [customer_id]}}
match: {{keys: [customer_id]}}
apply: {{mode: upsert, table: crm_current.customers_{n}}}
""",
        env={},
    )
    zone = LandingZone(local_root=tmp_path, prefix=str(tmp_path / "Files" / "landing"))
    return feed, zone, extractor, n


def run(spark, feed, zone, run_id="run", transform=True):
    """What the pipeline does: land; if not skipped, load bronze and apply."""
    landed = runner.land_batch(spark, feed, zone, run_id, transform_configured=transform)
    if landed["outcome"] == "skipped":
        return landed, None, None
    loaded = runner.load_bronze(spark, feed, zone, landed["batch_id"], run_id)
    applied = runner.apply_batch(spark, feed, zone, landed["batch_id"], run_id)
    return landed, loaded, applied


ROWS = [{"customer_id": 1, "name": "Ann"}, {"customer_id": 2, "name": "Bob"}]


def test_append_batch_bronze_is_unchanged_and_replay_safe(spark, env):
    feed, zone, extractor, _ = env
    extractor.rows = ROWS
    landed, loaded, _ = run(spark, feed, zone)
    assert landed["outcome"] == "landed" and loaded["rows_in_batch"] == 2
    # Load the same batch again (e.g. a retry): bronze still holds it once.
    control.BatchRegistry(spark).mark(landed["batch_id"], control.LANDED)
    runner.load_bronze(spark, feed, zone, landed["batch_id"], "retry")
    assert spark.table(feed.bronze.table).count() == 2


def test_a_new_delivery_flows_to_the_current_state_target(spark, env):
    feed, zone, extractor, _ = env
    extractor.rows = ROWS
    run(spark, feed, zone, "r1")
    extractor.rows = [{"customer_id": 1, "name": "Ann B"}, {"customer_id": 3, "name": "Cy"}]
    _, _, applied = run(spark, feed, zone, "r2")
    assert (applied["inserted"], applied["updated"], applied["unchanged"]) == (1, 1, 0)
    assert spark.table(feed.bronze.table).count() == 4  # bronze keeps both deliveries
    assert spark.table(feed.apply.table).count() == 3  # current state: one row per key
    record = control.StageRegistry(spark).get(applied["batch_id"], control.APPLY)
    assert record.status == control.SUCCEEDED


def test_unchanged_source_is_a_recorded_no_change_check(spark, env):
    feed, zone, extractor, n = env
    extractor.rows = ROWS
    run(spark, feed, zone, "r1", transform=False)
    again, _, _ = run(spark, feed, zone, "r2", transform=False)
    assert again["outcome"] == "skipped" and extractor.landings == 1
    checks = [r["outcome"] for r in spark.table(f"ctl.source_check_{n}").orderBy("checked_at").collect()]
    assert checks == ["new_batch", "no_change"]


def test_a_failed_transform_is_resumed_without_extracting_again(spark, env):
    feed, zone, extractor, _ = env
    extractor.rows = ROWS
    landed, _, _ = run(spark, feed, zone, "r1")
    stages = control.StageRegistry(spark)
    stages.start(
        batch_id=landed["batch_id"],
        stage=control.TRANSFORM,
        feed=feed.name,
        target=None,
        landed_at=None,
        pipeline_run_id="r1",
    )
    stages.finish(landed["batch_id"], control.TRANSFORM, control.FAILED, error="dbt test failed")

    again = runner.land_batch(spark, feed, zone, "r2", transform_configured=True)
    assert again["outcome"] == "resume_downstream" and again["pending"] == ["transform"]
    assert extractor.landings == 1  # same batch: nothing extracted or loaded again
    assert runner.load_bronze(spark, feed, zone, landed["batch_id"], "r2")["outcome"] == "skipped"
    assert runner.apply_batch(spark, feed, zone, landed["batch_id"], "r2")["outcome"] == "skipped"


def test_failure_after_the_target_commit_is_recovered_by_a_rerun(spark, env, monkeypatch):
    feed, zone, extractor, _ = env
    extractor.rows = ROWS
    landed = runner.land_batch(spark, feed, zone, "r1")
    runner.load_bronze(spark, feed, zone, landed["batch_id"], "r1")

    original = control.StageRegistry.finish

    def crash_on_success(self, batch_id, stage, status, **kwargs):
        if status == control.SUCCEEDED:
            raise ConnectionError("lost the control table write")
        return original(self, batch_id, stage, status, **kwargs)

    monkeypatch.setattr(control.StageRegistry, "finish", crash_on_success)
    with pytest.raises(ConnectionError):
        runner.apply_batch(spark, feed, zone, landed["batch_id"], "r1")
    assert spark.table(feed.apply.table).count() == 2  # the MERGE committed
    monkeypatch.setattr(control.StageRegistry, "finish", original)

    again = runner.land_batch(spark, feed, zone, "r2", transform_configured=False)
    assert again["outcome"] == "resume_downstream" and again["pending"] == ["apply"]
    applied = runner.apply_batch(spark, feed, zone, landed["batch_id"], "r2")
    assert (applied["inserted"], applied["updated"], applied["unchanged"]) == (0, 0, 2)  # replay is a no-op
    assert control.StageRegistry(spark).get(landed["batch_id"], control.APPLY).status == control.SUCCEEDED


def test_an_older_delivery_cant_roll_the_target_back(spark, env):
    feed, zone, extractor, _ = env
    extractor.rows = ROWS
    first = runner.land_batch(spark, feed, zone, "r1")
    runner.load_bronze(spark, feed, zone, first["batch_id"], "r1")
    extractor.rows = [{"customer_id": 1, "name": "Ann B"}]
    run(spark, feed, zone, "r2")  # the newer delivery is applied first
    with pytest.raises(runner.OutOfOrderApply, match="roll the target back"):
        runner.apply_batch(spark, feed, zone, first["batch_id"], "r3")
    assert spark.table(feed.apply.table).where("customer_id = 1").collect()[0]["name"] == "Ann B"


def test_a_rejected_delivery_is_recorded_and_bronze_keeps_it(spark, env):
    feed, zone, extractor, n = env
    extractor.rows = [*ROWS, {"customer_id": 2, "name": "Bob again"}]
    landed = runner.land_batch(spark, feed, zone, "r1")
    runner.load_bronze(spark, feed, zone, landed["batch_id"], "r1")
    with pytest.raises(RejectedDelivery):
        runner.apply_batch(spark, feed, zone, landed["batch_id"], "r1")
    record = spark.table(f"ctl.stage_log_{n}").collect()[0]
    assert (record["status"], record["rejected"]) == ("failed", 2)
    assert spark.table(feed.bronze.table).count() == 3  # the delivery is kept as evidence
    assert not spark.catalog.tableExists(feed.apply.table)


def test_scd2_rebuilds_late_arrivals_from_the_deliveries_in_bronze(spark, env):
    _, zone, extractor, n = env
    feed = parse_feed(
        f"""
name: customers_h{n}
system: crm
source: {{type: http_file, uri: "https://example.test/h.parquet", format: parquet,
          contract: {{sequence: [day]}}}}
bronze: {{table: crm.customers_h{n}, strategy: append_batch}}
match: {{keys: [customer_id]}}
apply: {{mode: scd2, table: crm_history.customers_h{n}}}
""",
        env={},
    )
    spark.sql("CREATE SCHEMA IF NOT EXISTS crm_history")
    for rows in ([(1, "new", 1)], [(1, "new", 7)], [(1, "paused", 4)]):  # day 4 arrives last
        extractor.rows = [{"customer_id": k, "status": s, "day": d} for k, s, d in rows]
        run(spark, feed, zone, transform=False)
    history = spark.table(feed.apply.table).orderBy("_valid_from").collect()
    assert [(r["status"], r["_valid_from"], r["_valid_to"]) for r in history] == [
        ("new", 1, 4),
        ("paused", 4, 7),
        ("new", 7, None),  # only recoverable from the day-7 delivery kept in bronze
    ]
