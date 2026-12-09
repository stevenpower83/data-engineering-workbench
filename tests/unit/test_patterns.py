"""Feed record-handling sections: backward compatibility, and valid vs invalid combinations."""

import pytest

from workbench.config import ConfigError, parse_feed

BASE = """
name: customers
system: crm
source:
  type: http_file
  uri: https://example.test/customers.parquet
  format: parquet
{contract}
bronze: {{table: crm.customers, strategy: append_batch}}
{sections}
"""

UPSERT = """
match: {keys: [customer_id]}
apply: {mode: upsert, table: crm_current.customers}
"""


def feed(sections: str = "", contract: str = ""):
    return parse_feed(BASE.format(sections=sections, contract=contract), env={})


def test_a_feed_without_new_sections_keeps_the_original_behaviour():
    f = feed()
    assert f.bronze.strategy == "append_batch"
    assert f.apply is None and f.patterns.match is None and f.patterns.compare is None
    assert f.patterns.extract.mode == "snapshot"
    assert f.patterns.contract.delivery == "unknown"  # never assumed complete


def test_upsert_with_defaults():
    f = feed(UPSERT)
    assert f.apply.mode == "upsert" and f.apply.table == "crm_current.customers"
    assert f.patterns.match.keys == ("customer_id",)
    assert f.patterns.match.duplicates == "reject"
    assert f.patterns.compare is None  # row hash over every non-key business column at apply time


def test_composite_and_system_qualified_keys():
    f = feed("""
match: {keys: [student_id, enrolment_id], qualify_with_system: true}
apply: {mode: upsert, table: crm_current.enrolments}
""")
    assert f.patterns.match.key_columns() == ("_source_system", "student_id", "enrolment_id")


def test_latest_per_key_with_a_sequence():
    f = feed(
        UPSERT.replace("[customer_id]}", "[customer_id], duplicates: latest}"),
        contract="  contract: {delivery: complete, sequence: [modified_at, version]}",
    )
    assert f.patterns.contract.sequence == ("modified_at", "version")
    assert f.patterns.match.duplicates == "latest"


def test_compare_options():
    f = feed(UPSERT + "compare: {mode: columns, columns: [name, status]}\n")
    assert f.patterns.compare.mode == "columns" and f.patterns.compare.columns == ("name", "status")
    f = feed(UPSERT + "compare: {mode: always, reason: source sends only changed rows}\n")
    assert f.patterns.compare.mode == "always"


@pytest.mark.parametrize(
    "sections, contract, message",
    [
        ("apply: {mode: upsert, table: crm_current.customers}", "", "needs match.keys"),
        ("match: {keys: [customer_id]}", "", "only take effect with an apply section"),
        (UPSERT.replace("[customer_id]}", "[customer_id], duplicates: latest}"), "", "needs source.contract.sequence"),
        (UPSERT + "compare: {columns: [customer_id, name]}", "", "can't include match keys"),
        (UPSERT + "compare: {columns: [name], exclude: [status]}", "", "not both"),
        (UPSERT + "compare: {mode: always}", "", "give compare.reason"),
        (UPSERT + "compare: {mode: row_hash, reason: x}", "", "only applies to mode: always"),
        (UPSERT.replace("crm_current.customers", "crm.customers"), "", "must differ from bronze.table"),
        (UPSERT.replace("crm_current.customers", "customers"), "", "schema.table"),
        (UPSERT + "compare: {exclude: [_ingested_at]}", "", "pipeline metadata"),
        (UPSERT.replace("[customer_id]", "[id, ID]"), "", "twice"),
        (UPSERT.replace("upsert,", "upsert, delete: none,"), "", "unknown settings"),
        ("", "  contract: {deletes: soft_flag}", "needs source.contract.flag_column"),
        ("", "  contract: {delivery: maybe}", "source.contract.delivery"),
        (UPSERT, "  contract: {sequence: [customer_id]}", "can't be a match key"),
    ],
)
def test_invalid_combinations_fail_before_any_work(sections, contract, message):
    with pytest.raises(ConfigError, match=message):
        feed(sections, contract)


@pytest.mark.parametrize(
    "sections",
    [
        "extract: {mode: watermark}",
        "extract: {mode: cdc}",
        UPSERT.replace("upsert,", "range_replace,"),
    ],
)
def test_planned_features_are_not_accepted_as_working_configuration(sections):
    with pytest.raises(ConfigError, match="planned, not implemented yet"):
        feed(sections)


COMPLETE = "  contract: {delivery: complete}"
TOMBSTONES = "  contract: {deletes: tombstone, flag_column: is_deleted}"


def test_missing_key_deletes_on_a_complete_consistent_snapshot():
    f = feed(UPSERT.replace("upsert,", "upsert, deletes: missing_keys, max_delete_fraction: 0.5,"), COMPLETE)
    assert f.apply.deletes == "missing_keys" and f.apply.max_delete_fraction == 0.5
    assert feed(UPSERT.replace("upsert,", "upsert, deletes: missing_keys,"), COMPLETE).apply.max_delete_fraction == 0.2


def test_tombstone_deletes():
    f = feed(UPSERT.replace("upsert,", "upsert, deletes: tombstone,"), TOMBSTONES)
    assert f.apply.deletes == "tombstone" and f.patterns.contract.flag_column == "is_deleted"


MISSING = UPSERT.replace("upsert,", "upsert, deletes: missing_keys,")


@pytest.mark.parametrize(
    "sections, contract, message",
    [
        (MISSING, "", "needs source.contract.delivery: complete"),
        (MISSING, "  contract: {delivery: partial}", "isn't a delete"),
        (UPSERT.replace("upsert,", "upsert, deletes: tombstone,"), "", "needs source.contract.deletes: tombstone"),
        (UPSERT, TOMBSTONES, "set apply.deletes: tombstone"),
        (UPSERT.replace("upsert,", "upsert, max_delete_fraction: 0.5,"), "", "only applies to deletes: missing_keys"),
        (MISSING.replace("missing_keys,", "missing_keys, max_delete_fraction: 0,"), COMPLETE, "must be a number"),
        (MISSING.replace("missing_keys,", "missing_keys, max_delete_fraction: 2,"), COMPLETE, "must be a number"),
    ],
)
def test_deletes_need_the_source_promise_that_makes_them_safe(sections, contract, message):
    with pytest.raises(ConfigError, match=message):
        feed(sections, contract)


def test_missing_key_deletes_are_refused_for_a_source_that_isnt_a_consistent_snapshot():
    text = BASE.format(sections=MISSING, contract=COMPLETE).replace("http_file", "odata").replace("parquet", "json")
    with pytest.raises(ConfigError, match="consistent snapshot"):
        parse_feed(text, env={})


SCD2 = UPSERT.replace("upsert,", "scd2,")
SEQ = "  contract: {sequence: [modified_at]}"


def test_scd2_with_one_sequence_column():
    f = feed(SCD2, SEQ)
    assert f.apply.mode == "scd2" and f.patterns.contract.sequence == ("modified_at",)
    f = feed(
        SCD2.replace("scd2,", "scd2, deletes: tombstone,"),
        "  contract: {sequence: [modified_at], deletes: tombstone, flag_column: is_deleted}",
    )
    assert f.apply.deletes == "tombstone"


@pytest.mark.parametrize(
    "sections, contract, message",
    [
        (SCD2, "", "exactly one source.contract.sequence"),
        (SCD2, "  contract: {sequence: [modified_at, version]}", "exactly one"),
        (SCD2 + "compare: {mode: columns, columns: [name]}", SEQ, "needs compare.mode: row_hash"),
        (
            SCD2.replace("scd2,", "scd2, deletes: missing_keys,"),
            "  contract: {delivery: complete, sequence: [m]}",
            "use tombstones",
        ),
        (SCD2.replace("[customer_id]}", "[customer_id], duplicates: latest}"), SEQ, "keeps every version"),
    ],
)
def test_scd2_needs_a_single_source_sequence(sections, contract, message):
    with pytest.raises(ConfigError, match=message):
        feed(sections, contract)


def test_soft_delete_flag_is_a_declared_source_capability():
    f = feed(UPSERT, contract="  contract: {deletes: soft_flag, flag_column: is_deleted}")
    assert f.patterns.contract.deletes == "soft_flag" and f.patterns.contract.flag_column == "is_deleted"


def test_the_documented_example_feed_is_valid():
    from pathlib import Path

    from workbench.config import load_feed

    example = load_feed(Path(__file__).resolve().parents[2] / "examples" / "patterns" / "enrolments.yml", env={})
    assert example.patterns.match.key_columns() == ("student_id", "enrolment_id")
    assert example.patterns.contract.sequence == ("modified_at",)
