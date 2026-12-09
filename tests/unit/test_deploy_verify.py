"""The integration check's rules: the control tables, bronze and the run's evidence must agree."""

from dataclasses import replace
from pathlib import Path

import pytest

from deploy.verify import RunFacts, assess
from workbench.config import parse_feed

ORDERS = parse_feed(Path("feeds/jaffle_orders.yml").read_text(encoding="utf-8"))
CUSTOMERS = parse_feed(Path("feeds/northwind_customers.yml").read_text(encoding="utf-8"))

CHECK = {"feed": "f", "outcome": "new_batch", "batch_id": "b1", "pipeline_run_id": "r1", "error": None}
LOADED = RunFacts(
    checks=[CHECK],
    batch={"batch_id": "b1", "status": "succeeded", "bronze_table": "jaffle.orders", "rows_loaded": 99},
    bronze_rows=99,
)
EVIDENCE = {"Land batch": {"batch_id": "b1", "outcome": "landed"}, "Load bronze": {"rows_in_batch": 99}}

APPLIED = RunFacts(
    checks=[CHECK],
    batch={"batch_id": "b1", "status": "succeeded", "bronze_table": CUSTOMERS.bronze.table, "rows_loaded": 91},
    stages={"apply": {"status": "succeeded"}, "transform": {"status": "succeeded"}},
    bronze_rows=91,
    current_rows=91,
    current_keys=91,
    current_null_keys=0,
)
APPLY_EVIDENCE = {
    "Land batch": {"batch_id": "b1"},
    "Apply records": {"inserted": 3, "updated": 2, "unchanged": 86, "stale": 0, "superseded": 0},
    "Transform dbt": {},
}


def test_a_consistent_new_batch_passes():
    assert assess(ORDERS, EVIDENCE, LOADED, transform_configured=False) == []


def test_a_no_change_run_passes_when_the_earlier_batch_is_intact():
    facts = replace(LOADED, checks=[{**CHECK, "outcome": "no_change"}])
    assert assess(ORDERS, {"Land batch": {"batch_id": "b1"}}, facts, transform_configured=True) == []


@pytest.mark.parametrize(
    "facts, evidence, message",
    [
        (replace(LOADED, checks=[]), EVIDENCE, "found 0"),
        (replace(LOADED, checks=[CHECK, CHECK]), EVIDENCE, "found 2"),
        (replace(LOADED, checks=[{**CHECK, "outcome": "failed", "error": "boom"}]), EVIDENCE, "failed check: boom"),
        (LOADED, {**EVIDENCE, "Land batch": {"batch_id": "other"}}, "Land batch reported other"),
        (replace(LOADED, batch=None), EVIDENCE, "no ctl.batch_log row"),
        (replace(LOADED, batch={**LOADED.batch, "status": "loading"}), EVIDENCE, "status is 'loading'"),
        (replace(LOADED, bronze_rows=98), {"Land batch": {"batch_id": "b1"}}, "holds 98 rows"),
        (LOADED, {**EVIDENCE, "Load bronze": {"rows_in_batch": 100}}, "reported 100 rows"),
        (replace(LOADED, bronze_null_keys=2), EVIDENCE, "null key"),
        (replace(LOADED, batch={**LOADED.batch, "rows_loaded": 0}, bronze_rows=0), EVIDENCE, "no rows loaded"),
    ],
)
def test_disagreements_are_reported(facts, evidence, message):
    problems = assess(ORDERS, evidence, facts, transform_configured=False)
    assert any(message in p for p in problems), problems


def test_a_consistent_apply_passes():
    assert assess(CUSTOMERS, APPLY_EVIDENCE, APPLIED, transform_configured=True) == []


@pytest.mark.parametrize(
    "facts, evidence, message",
    [
        (replace(APPLIED, stages={}), {"Land batch": {"batch_id": "b1"}}, "apply stage is missing"),
        (replace(APPLIED, current_rows=92), APPLY_EVIDENCE, "92 rows for 91 keys"),
        (replace(APPLIED, current_null_keys=1), APPLY_EVIDENCE, "null key"),
        (APPLIED, {**APPLY_EVIDENCE, "Apply records": {"inserted": 90}}, "classified 90 rows"),
        (
            replace(APPLIED, stages={"apply": {"status": "succeeded"}, "transform": {"status": "failed"}}),
            APPLY_EVIDENCE,
            "transform stage is 'failed'",
        ),
        (replace(APPLIED, stages={"apply": {"status": "succeeded"}}), APPLY_EVIDENCE, "no transform row"),
    ],
)
def test_apply_disagreements_are_reported(facts, evidence, message):
    problems = assess(CUSTOMERS, evidence, facts, transform_configured=True)
    assert any(message in p for p in problems), problems


def test_a_watermark_with_nothing_new_has_no_batch_to_check():
    facts = RunFacts(checks=[{**CHECK, "outcome": "no_change", "batch_id": None}])
    assert assess(ORDERS, {"Land batch": {"outcome": "skipped"}}, facts, transform_configured=True) == []
