"""rowhash-v1: the encoding rules that make a comparison hash trustworthy."""

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from workbench.rowhash import UnsupportedHashType, canonical_text, row_hash, spec_id

S2 = {"a": "string", "b": "string"}


def test_null_empty_string_and_the_letter_n_all_differ():
    hashes = {row_hash({"a": v, "b": "x"}, S2) for v in (None, "", "N", "S")}
    assert len(hashes) == 4


def test_embedded_delimiters_cant_shift_values_between_columns():
    assert row_hash({"a": "x|y", "b": "z"}, S2) != row_hash({"a": "x", "b": "y|z"}, S2)
    assert row_hash({"a": "1:S", "b": ""}, S2) != row_hash({"a": "1", "b": ":S"}, S2)
    # a value that looks like a whole frame
    assert row_hash({"a": "2:Sb", "b": None}, S2) != row_hash({"a": None, "b": "2:Sb"}, S2)


def test_column_order_and_name_case_dont_matter():
    one = row_hash({"a": "x", "b": "y"}, {"a": "string", "b": "string"})
    two = row_hash({"B": "y", "A": "x"}, {"B": "string", "A": "string"})
    assert one == two


def test_values_are_bound_to_their_column_names():
    assert row_hash({"a": "x", "b": None}, S2) != row_hash({"a": None, "b": "x"}, S2)


@pytest.mark.parametrize(
    "left, right",
    [
        (Decimal("1.10"), Decimal("1.1")),
        (Decimal("100"), Decimal("100.000")),
        (Decimal("-0.00"), Decimal("0")),
        (Decimal("0E-5"), Decimal("0")),
    ],
)
def test_equal_decimals_hash_equal_whatever_their_scale(left, right):
    columns = {"amount": "decimal(12,4)"}
    assert row_hash({"amount": left}, columns) == row_hash({"amount": right}, columns)


def test_different_decimals_differ():
    columns = {"amount": "decimal(12,4)"}
    assert row_hash({"amount": Decimal("1.1")}, columns) != row_hash({"amount": Decimal("1.01")}, columns)
    assert row_hash({"amount": Decimal("10")}, columns) != row_hash({"amount": Decimal("1")}, columns)


def test_the_same_instant_in_any_time_zone_hashes_equal():
    columns = {"at": "timestamp"}
    utc = datetime(2026, 12, 7, 1, 30, tzinfo=timezone.utc)
    sydney = utc.astimezone(timezone(timedelta(hours=11)))
    assert row_hash({"at": utc}, columns) == row_hash({"at": sydney}, columns)
    assert row_hash({"at": utc}, columns) != row_hash({"at": utc + timedelta(microseconds=1)}, columns)


def test_types_are_part_of_the_encoding():
    assert row_hash({"v": 1}, {"v": "int"}) != row_hash({"v": "1"}, {"v": "string"})
    assert row_hash({"v": True}, {"v": "boolean"}) != row_hash({"v": "true"}, {"v": "string"})
    assert row_hash({"v": 7}, {"v": "int"}) == row_hash({"v": 7}, {"v": "bigint"})  # same tag and text


def test_canonical_text_is_documented_and_pinned():
    text = canonical_text(
        {"Name": "Ann", "joined": date(2026, 1, 2), "score": None}, {"Name": "string", "joined": "date", "score": "int"}
    )
    assert text == "rowhash-v16:joined11:T2026-01-024:name4:SAnn5:score1:N"
    # Pinned so an accidental change to the encoding fails here, not silently in a target.
    assert row_hash({"a": "x", "b": None}, S2) == "a761754c201b0a34e29f00c49c0c7ec5875410bcd067d537a36ee4edc6c09365"


@pytest.mark.parametrize("spark_type", ["double", "float", "binary", "timestamp_ntz", "array<string>", "struct<a:int>"])
def test_types_without_a_stable_text_form_are_rejected(spark_type):
    with pytest.raises(UnsupportedHashType):
        row_hash({"v": None}, {"v": spark_type})


def test_spec_id_records_the_typed_column_list():
    base = spec_id({"a": "string", "b": "int"})
    assert base.startswith("rowhash-v1:sha256:")
    assert spec_id({"B": "int", "A": "string"}) == base
    assert spec_id({"a": "string", "b": "bigint"}) != base
    assert spec_id({"a": "string"}) != base


def test_duplicate_names_ignoring_case_are_rejected():
    with pytest.raises(ValueError, match="unique"):
        spec_id({"a": "string", "A": "string"})


def test_values_must_match_their_declared_type():
    with pytest.raises(TypeError):
        row_hash({"v": 1.5}, {"v": "decimal(10,2)"})
    with pytest.raises(TypeError):
        row_hash({"v": True}, {"v": "int"})
